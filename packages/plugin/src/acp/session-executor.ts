// @ts-nocheck
/**
 * Exact TypeScript-packaged mirror of `hapi-dsh/scripts/session-executor.mjs`
 * so `AcpRemoteGateway` and `AcpVirtualHarness` execute the single authoritative
 * SQLite `SessionExecutor` state machine across all ACP backends (both with and
 * without an external OS Broker daemon).
 */
import { execFileSync } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import fs from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";

const { DatabaseSync } = createRequire(import.meta.url)("node:sqlite");

function canonicalizeInput(value) {
  if (value === null || value === undefined) return value;
  if (typeof value !== "object") return value;
  if (Array.isArray(value)) return value.map(canonicalizeInput);
  const out = {};
  for (const key of Object.keys(value).sort()) {
    if (value[key] === undefined) continue;
    out[key] = canonicalizeInput(value[key]);
  }
  return out;
}

export function computeInputDigest(input) {
  const canonical = JSON.stringify(canonicalizeInput(input ?? null));
  return createHash("sha256").update(canonical, "utf8").digest("hex");
}

function extractAgyRemoteImagePathsLocal(text) {
  if (typeof text !== "string" || !text.includes("<AGY_REMOTE_IMAGES>")) return [];
  const match = /<AGY_REMOTE_IMAGES>([\s\S]*?)<\/AGY_REMOTE_IMAGES>/.exec(text);
  if (!match) return [];
  const lines = match[1].split("\n").map(l => l.trim()).filter(Boolean);
  for (const line of lines) {
    if (line.startsWith("[") && line.endsWith("]")) {
      try {
        const arr = JSON.parse(line);
        if (Array.isArray(arr)) return arr.filter(x => typeof x === "string");
      } catch {}
    }
  }
  return [];
}

function isContentAddressedAgyImagePathLocal(p) {
  return typeof p === "string" && /[0-9a-f]{24,64}\.(?:png|jpg|jpeg|webp|gif)$/i.test(p);
}

export function extractPromptMeta(params) {
  if (!params || typeof params !== "object") {
    return { normalizedText: "", hasAttachments: false, attachmentsVerifiable: false };
  }
  let hasAttachments = false;
  let hasUnverifiableAttachment = false;
  let imageCount = 0;
  if (Array.isArray(params.attachments) && params.attachments.length > 0) {
    hasAttachments = true;
    hasUnverifiableAttachment = true;
  }
  if (Array.isArray(params.images) && params.images.length > 0) {
    hasAttachments = true;
    imageCount += params.images.length;
  }
  const finish = (rawText) => {
    const normalizedText = rawText.replace(/\r\n/g, "\n").trim();
    const stagedPaths = hasAttachments ? extractAgyRemoteImagePathsLocal(normalizedText) : [];
    const attachmentsVerifiable = Boolean(
      hasAttachments
      && !hasUnverifiableAttachment
      && imageCount > 0
      && stagedPaths.length === imageCount
      && stagedPaths.every(isContentAddressedAgyImagePathLocal),
    );
    return { normalizedText, hasAttachments, attachmentsVerifiable };
  };
  if (typeof params.text === "string") return finish(params.text);
  if (typeof params.content === "string") return finish(params.content);
  if (Array.isArray(params.prompt)) {
    const parts = [];
    for (const block of params.prompt) {
      if (typeof block === "string") {
        parts.push(block);
      } else if (block && typeof block === "object") {
        if (block.type === "text" && typeof block.text === "string") {
          parts.push(block.text);
        } else {
          hasAttachments = true;
          if (block.type === "image" || block.type === "image_ref") {
            imageCount += 1;
          } else {
            hasUnverifiableAttachment = true;
          }
        }
      }
    }
    return finish(parts.join("\n"));
  }
  if (typeof params.prompt === "string") return finish(params.prompt);
  return finish("");
}

export function deriveHonestSessionStatus({
  accessMode = "managed",
  engineLabel = "Antigravity Desktop",
  linkState = "connected",
  phase = null,
  terminalKind = null,
  waitingPermission = false,
  rpcInFlight = false,
  trackedBackgroundTasks = [],
  detachedBackgroundWithoutNotice = false,
  dbNotFullyIdle = false,
  dbProbeState = null,
  foregroundSettled = false,
} = {}) {
  if (accessMode === "external_desktop") return `外部 ${engineLabel} 会话 · 不支持实时回合状态感知`;
  if (accessMode === "unsupported") return `${engineLabel} 会话 · 不支持实时回合状态感知`;
  if (linkState === "reconnecting") return "重连中";
  if (waitingPermission) return "等待权限确认";
  if (rpcInFlight || phase === "running") return "执行中";
  if (Array.isArray(trackedBackgroundTasks) && trackedBackgroundTasks.length > 0) return "等待后台任务";
  if ((foregroundSettled || phase === "waiting_background") && detachedBackgroundWithoutNotice) {
    return "前台请求已结束 · 此后台任务不支持结束通知";
  }
  if (dbProbeState === "unreadable" && (foregroundSettled || phase === "waiting_background")) {
    return "前台请求已结束 · 无法读取源机状态库";
  }
  if (dbNotFullyIdle || dbProbeState === "active") return "引擎报告会话仍有活动";
  if (terminalKind === "interrupted") return "已中断";
  if (terminalKind === "aborted") return "已取消";
  if (terminalKind === "error") return "执行失败";
  if (terminalKind === "completed" || foregroundSettled) return "已完成";
  return "空闲";
}

function isOsPidAliveLocal(pid) {
  if (!Number.isInteger(pid) || pid <= 0) return false;
  try {
    process.kill(pid, 0);
    return true;
  } catch (err) {
    return err?.code === "EPERM";
  }
}

export function verifyTrackedTasksStillAlive(trackedTasks, { dbProbeState = null } = {}) {
  const list = Array.isArray(trackedTasks) ? trackedTasks : [];
  if (list.length === 0) return { remainingTasks: [], clearedCount: 0 };
  if (dbProbeState !== "idle") return { remainingTasks: list, clearedCount: 0 };
  const remaining = [];
  let clearedCount = 0;
  for (const task of list) {
    const rawPid = task && typeof task === "object" ? (task.pid ?? task.processId ?? null) : null;
    const numericPid = typeof rawPid === "number"
      ? rawPid
      : (typeof rawPid === "string" && /^\d+$/.test(rawPid.trim()) ? Number(rawPid.trim()) : null);
    if (numericPid !== null && isOsPidAliveLocal(numericPid)) {
      remaining.push(task);
    } else {
      clearedCount += 1;
    }
  }
  return { remainingTasks: remaining, clearedCount };
}

export const EXECUTOR_SCHEMA_VERSION = 3;
const DEFAULT_LEASE_TTL_MS = 15_000;
const liveInProcessBrokerIds = new Set();

const KNOWN_NON_AGY_BACKENDS = new Set([
  'claude',
  'hermes',
  'opencode',
  'cursor',
  'pi',
  'codex',
]);

const MIME_TO_EXT = {
  'image/png': 'png',
  'image/jpeg': 'jpg',
  'image/jpg': 'jpg',
  'image/webp': 'webp',
  'image/gif': 'gif',
};

export interface SessionExecutor {
  db: any;
  dbPath: string | null;
  brokerId: string;
  attachmentSpoolDir: string | null;
  schemaVersion: number;
  isClosed(): boolean;
  enqueue(args: Record<string, any>): Record<string, any>;
  operate(args: Record<string, any>): Record<string, any>;
  seedLegacyUnverifiedItem(args: Record<string, any>): Record<string, any>;
  bindNativeUserAnchor(args: Record<string, any>): Record<string, any>;
  listNativeUserBindings(rawSessionId: string, engineKey?: string | null): Record<string, string>;
  claimDirectPrompt(args: Record<string, any>): Record<string, any>;
  claimAndBindDispatch(args: Record<string, any>): Record<string, any>;
  markSentConfirmed(args: Record<string, any>): Record<string, any>;
  releaseReservedBeforeWrite(args: Record<string, any>): Record<string, any>;
  releaseReservationBeforeWrite(args: Record<string, any>): Record<string, any>;
  releaseOnPreAdmissionRejection(args: Record<string, any>): Record<string, any>;
  onPromptSettled(args: Record<string, any>): Record<string, any>;
  updateBackgroundTasks(args: Record<string, any>): Record<string, any>;
  onEngineExited(args: Record<string, any>): Record<string, any>;
  recoverOnBrokerStart(args?: Record<string, any>): Record<string, any>;
  markCancelDispatched(args: Record<string, any>): Record<string, any>;
  requestDirectCancel(args: Record<string, any>): Record<string, any>;
  recordOperateDispatchOutcome(operationId: string, dispatch: Record<string, any>): boolean;
  recordOpDispatchOutcome(args: { operationId: string; dispatchOutcome: Record<string, any> }): boolean;
  lookupOperationOutcome(rawSessionId: string, operationId: string, engineKey?: string | null): Record<string, any> | null;
  getSnapshot(rawSessionId: string, options?: Record<string, any>): Record<string, any>;
  getRunOutcome(runId: string): Record<string, any> | null;
  getKnownRunOutcomes(runs: Array<{ sourceSessionId?: string; runId?: string; operationId?: string }>): Array<Record<string, any>>;
  getExitRunOutcomesForQuery(args: Record<string, any>): Array<Record<string, any>>;
  close(): void;
  [key: string]: any;
}

export function isAntigravityEngineKey(engineKey?: string | null): boolean {
  const raw = typeof engineKey === 'string' ? engineKey.trim() : '';
  if (!raw) return true;
  const base = raw.split(':')[0];
  return !KNOWN_NON_AGY_BACKENDS.has(base);
}

export function resolveExecutorSessionKey(
  rawSessionId: string,
  engineKey: string | null = null,
): { sessionKey: string; nativeSessionId: string; baseBackend: string } {
  assertValidSourceSessionId(rawSessionId);
  const explicitEngine = typeof engineKey === 'string' && engineKey.trim() ? engineKey.trim() : null;
  if (explicitEngine) {
    const baseBackend = explicitEngine.split(':')[0];
    if (!KNOWN_NON_AGY_BACKENDS.has(baseBackend)) {
      let nativeSessionId = rawSessionId;
      if (rawSessionId.startsWith('antigravity:')) {
        nativeSessionId = rawSessionId.slice('antigravity:'.length);
      } else if (rawSessionId.startsWith('antigravity-desktop:')) {
        nativeSessionId = rawSessionId.slice('antigravity-desktop:'.length);
      } else if (rawSessionId.startsWith(`${baseBackend}:`)) {
        nativeSessionId = rawSessionId.slice(baseBackend.length + 1);
      }
      assertValidSourceSessionId(nativeSessionId);
      return {
        sessionKey: nativeSessionId,
        nativeSessionId,
        baseBackend: baseBackend === 'antigravity-desktop' ? 'antigravity' : baseBackend,
      };
    }
    const prefix = `${baseBackend}:`;
    const nativeSessionId = rawSessionId.startsWith(prefix)
      ? rawSessionId.slice(prefix.length)
      : rawSessionId;
    assertValidSourceSessionId(nativeSessionId);
    return {
      sessionKey: `${baseBackend}:${nativeSessionId}`,
      nativeSessionId,
      baseBackend,
    };
  }

  const colonIdx = rawSessionId.indexOf(':');
  if (colonIdx > 0) {
    const prefixBackend = rawSessionId.slice(0, colonIdx);
    const rest = rawSessionId.slice(colonIdx + 1);
    if ((prefixBackend === 'antigravity' || prefixBackend === 'antigravity-desktop') && rest) {
      assertValidSourceSessionId(rest);
      return {
        sessionKey: rest,
        nativeSessionId: rest,
        baseBackend: 'antigravity',
      };
    }
    if (KNOWN_NON_AGY_BACKENDS.has(prefixBackend) && rest) {
      assertValidSourceSessionId(rest);
      return {
        sessionKey: rawSessionId,
        nativeSessionId: rest,
        baseBackend: prefixBackend,
      };
    }
  }

  return {
    sessionKey: rawSessionId,
    nativeSessionId: rawSessionId,
    baseBackend: 'antigravity',
  };
}

export function resolveExecutorSessionKeyString(rawSessionId: string, engineKey: string | null = null): string {
  return resolveExecutorSessionKey(rawSessionId, engineKey).sessionKey;
}

function parseImageBufferDimensions(buf) {
  if (!Buffer.isBuffer(buf) || buf.length < 10) return null;
  if (
    buf.length >= 24
    && buf[0] === 0x89 && buf[1] === 0x50 && buf[2] === 0x4e && buf[3] === 0x47
    && buf[4] === 0x0d && buf[5] === 0x0a && buf[6] === 0x1a && buf[7] === 0x0a
  ) {
    const width = buf.readUInt32BE(16);
    const height = buf.readUInt32BE(20);
    if (width > 0 && height > 0) return { width, height };
  }
  if (buf[0] === 0x47 && buf[1] === 0x49 && buf[2] === 0x46 && buf[3] === 0x38) {
    const width = buf.readUInt16LE(6);
    const height = buf.readUInt16LE(8);
    if (width > 0 && height > 0) return { width, height };
  }
  if (
    buf.length >= 30
    && buf.toString('ascii', 0, 4) === 'RIFF'
    && buf.toString('ascii', 8, 12) === 'WEBP'
  ) {
    const chunk = buf.toString('ascii', 12, 16);
    if (chunk === 'VP8 ' && buf.length >= 30) {
      const width = buf.readUInt16LE(26) & 0x3fff;
      const height = buf.readUInt16LE(28) & 0x3fff;
      if (width > 0 && height > 0) return { width, height };
    } else if (chunk === 'VP8L' && buf.length >= 25) {
      const b0 = buf[21], b1 = buf[22], b2 = buf[23], b3 = buf[24];
      const width = 1 + (((b1 & 0x3f) << 8) | b0);
      const height = 1 + (((b3 & 0x0f) << 10) | (b2 << 2) | ((b1 & 0xc0) >> 6));
      if (width > 0 && height > 0) return { width, height };
    } else if (chunk === 'VP8X' && buf.length >= 30) {
      const width = 1 + buf.readUIntLE(24, 3);
      const height = 1 + buf.readUIntLE(27, 3);
      if (width > 0 && height > 0) return { width, height };
    }
  }
  if (buf[0] === 0xff && buf[1] === 0xd8) {
    let offset = 2;
    while (offset + 8 < buf.length) {
      if (buf[offset] !== 0xff) { offset += 1; continue; }
      const marker = buf[offset + 1];
      if (marker === 0xff) { offset += 1; continue; }
      if (marker === 0xd8 || marker === 0xd9) { offset += 2; continue; }
      const segLen = buf.readUInt16BE(offset + 2);
      if (segLen < 2 || offset + 2 + segLen > buf.length) break;
      if (
        (marker >= 0xc0 && marker <= 0xc3)
        || (marker >= 0xc5 && marker <= 0xc7)
        || (marker >= 0xc9 && marker <= 0xcb)
        || (marker >= 0xcd && marker <= 0xcf)
      ) {
        if (offset + 9 <= buf.length) {
          const height = buf.readUInt16BE(offset + 5);
          const width = buf.readUInt16BE(offset + 7);
          if (width > 0 && height > 0) return { width, height };
        }
        break;
      }
      offset += 2 + segLen;
    }
  }
  return null;
}

function spillBase64ImageToDisk(rawBase64, mimeType, spoolDir, existingAttachmentId = null) {
  const trimmedMime = typeof mimeType === 'string' && mimeType.trim() ? mimeType.trim() : 'application/octet-stream';
  let cleanBase64 = String(rawBase64 || '');
  const dataUrlMatch = /^data:([^;,]+);base64,(.+)$/s.exec(cleanBase64);
  if (dataUrlMatch) {
    cleanBase64 = dataUrlMatch[2];
  }
  const buf = Buffer.from(cleanBase64, 'base64');
  const dims = parseImageBufferDimensions(buf);
  const sha256 = createHash('sha256').update(buf).digest('hex');
  const ext = MIME_TO_EXT[trimmedMime.toLowerCase()] || 'bin';
  fs.mkdirSync(spoolDir, { recursive: true });
  const targetPath = path.join(spoolDir, `${sha256}.${ext}`);
  if (!fs.existsSync(targetPath)) {
    const tmpPath = `${targetPath}.${process.pid}.${randomUUID()}.tmp`;
    fs.writeFileSync(tmpPath, buf);
    try {
      fs.renameSync(tmpPath, targetPath);
    } catch (err) {
      try { fs.unlinkSync(tmpPath); } catch {}
      if (!fs.existsSync(targetPath)) throw err;
    }
  }
  return {
    type: 'image_ref',
    path: targetPath,
    mimeType: trimmedMime,
    mediaType: trimmedMime,
    attachmentId: typeof existingAttachmentId === 'string' && existingAttachmentId.trim()
      ? existingAttachmentId.trim()
      : `att:${sha256.slice(0, 24)}`,
    bytes: buf.length,
    ...(dims ? { width: dims.width, height: dims.height } : {}),
    sha256,
  };
}

export function spillPromptBlocksToDisk(blocks: unknown[], spoolDir?: string | null): any[] {
  if (!Array.isArray(blocks)) return [];
  return blocks.map((block: any) => {
    if (!block || typeof block !== 'object') return block;
    if (block.type === 'image_ref') {
      if (typeof block.path !== 'string' || !block.path.trim() || typeof block.mimeType !== 'string' || !block.mimeType.trim()) {
        throw makeError('INVALID_IMAGE_REF_BLOCK', 'Every image_ref block must include non-empty path and mimeType.');
      }
      const trimmedMime = block.mimeType.trim();
      return {
        type: 'image_ref',
        path: block.path.trim(),
        mimeType: trimmedMime,
        mediaType: trimmedMime,
        ...(typeof block.attachmentId === 'string' && block.attachmentId.trim() ? { attachmentId: block.attachmentId.trim() } : {}),
        ...(typeof block.bytes === 'number' && Number.isFinite(block.bytes) ? { bytes: Math.max(0, Math.trunc(block.bytes)) } : {}),
        ...(typeof block.width === 'number' && Number.isFinite(block.width) && block.width > 0 ? { width: Math.trunc(block.width) } : {}),
        ...(typeof block.height === 'number' && Number.isFinite(block.height) && block.height > 0 ? { height: Math.trunc(block.height) } : {}),
        ...(typeof block.sha256 === 'string' && block.sha256.trim() ? { sha256: block.sha256.trim() } : {}),
      };
    }
    if (block.type === 'image') {
      if (typeof block.mimeType !== 'string' || !block.mimeType.trim() || typeof block.data !== 'string') {
        throw makeError('INVALID_IMAGE_BLOCK', 'Every image block must include mimeType and base64 data.');
      }
      if (typeof spoolDir === 'string' && spoolDir.trim()) {
        return spillBase64ImageToDisk(block.data, block.mimeType, spoolDir.trim(), block.attachmentId);
      }
      return { type: 'image', mimeType: block.mimeType.trim(), data: block.data };
    }
    return block;
  });
}

export function materializePromptBlocksForDispatch(blocks: unknown[]): any[] {
  if (!Array.isArray(blocks)) return [];
  return blocks.map((block) => {
    if (!block || typeof block !== 'object') return block;
    if (block.type === 'image_ref') {
      if (typeof block.path !== 'string' || !block.path.trim() || typeof block.mimeType !== 'string' || !block.mimeType.trim()) {
        throw makeError('INVALID_IMAGE_REF_BLOCK', 'image_ref block is missing path or mimeType at dispatch time.');
      }
      let buf;
      try {
        // perf-gate-allow: bounded <=10 staged prompt image_ref attachments on dispatch
        buf = fs.readFileSync(block.path);
      } catch (err) {
        throw makeError('ATTACHMENT_READ_FAILED', `Failed to read queued attachment ${block.path}: ${err?.message || 'read failed'}`);
      }
      return {
        type: 'image',
        mimeType: block.mimeType,
        data: buf.toString('base64'),
      };
    }
    return block;
  });
}

function scrubStructuredInputBase64(structuredInput, spoolDir) {
  if (!Array.isArray(structuredInput) || typeof spoolDir !== 'string' || !spoolDir.trim()) {
    return structuredInput;
  }
  let changed = false;
  const next = structuredInput.map((part) => {
    if (part && typeof part === 'object' && part.type === 'image' && typeof part.url === 'string') {
      const m = /^data:([^;,]+);base64,(.+)$/s.exec(part.url);
      if (m) {
        changed = true;
        const ref = spillBase64ImageToDisk(m[2], m[1], spoolDir.trim(), part.attachmentId);
        return {
          type: 'image_ref',
          path: ref.path,
          mimeType: ref.mimeType,
          attachmentId: ref.attachmentId,
          bytes: ref.bytes,
        };
      }
    }
    return part;
  });
  return changed ? next : structuredInput;
}

function compactPayloadForSnapshot(payload, spoolDir) {
  if (!payload || typeof payload !== 'object') return {};
  let changed = false;
  let nextPrompt = payload.prompt;
  if (Array.isArray(payload.prompt)) {
    nextPrompt = payload.prompt.map((b) => {
      if (b && typeof b === 'object' && b.type === 'image' && typeof b.data === 'string') {
        changed = true;
        if (typeof spoolDir === 'string' && spoolDir.trim()) {
          try {
            return spillBase64ImageToDisk(b.data, b.mimeType || 'application/octet-stream', spoolDir.trim(), b.attachmentId);
          } catch {
            // Fall through to metadata-only projection if spool dir is unwritable during read snapshot.
          }
        }
        return {
          type: 'image_ref',
          path: '',
          mimeType: typeof b.mimeType === 'string' ? b.mimeType : 'application/octet-stream',
          ...(typeof b.attachmentId === 'string' ? { attachmentId: b.attachmentId } : {}),
          bytes: Math.floor((b.data.length * 3) / 4),
        };
      }
      return b;
    });
  }
  const nextStructured = scrubStructuredInputBase64(payload.structuredInput, spoolDir);
  if (nextStructured !== payload.structuredInput) changed = true;
  if (!changed) return payload;
  return {
    ...payload,
    ...(Array.isArray(nextPrompt) ? { prompt: nextPrompt } : {}),
    ...(Array.isArray(nextStructured) ? { structuredInput: nextStructured } : {}),
  };
}

function assertValidSourceSessionId(sourceSessionId) {
  if (
    typeof sourceSessionId !== 'string'
    || !sourceSessionId.trim()
    || sourceSessionId !== sourceSessionId.trim()
    || sourceSessionId.includes('\0')
    || sourceSessionId.includes('/')
    || sourceSessionId.includes('\\')
    || sourceSessionId === '.'
    || sourceSessionId === '..'
    || sourceSessionId.includes('..')
  ) {
    throw makeError('INVALID_SESSION_ID', `sourceSessionId must be a safe single path component: ${String(sourceSessionId)}`);
  }
}

function sourceTasks(persisted, observed) {
  if (!Array.isArray(observed)) return persisted;
  const ids = new Set(observed.map(task => task.id));
  return [...persisted.filter(task => task.source !== 'broker' && !ids.has(task.id)), ...observed];
}

function probedTasks(session, probe) {
  const persisted = parseJsonSafe(session.background_wait_json, []);
  return sourceTasks(persisted, probe?.state === 'unreadable' ? undefined : probe?.trackedTasks);
}

function evaluateBackgroundWait({
  stopReasonMissing = false,
  bgTasks = [],
  detachedBgWithoutNotice = false,
  dbProbeState = null,
  prevDbNotFullyIdle = false,
  prevDbProbeState = null,
}) {
  const effectiveDbProbeState = (dbProbeState === 'active' || dbProbeState === 'idle' || dbProbeState === 'unreadable')
    ? dbProbeState
    : (prevDbProbeState === 'active' || prevDbProbeState === 'unreadable'
      ? prevDbProbeState
      : (prevDbNotFullyIdle ? 'active' : 'idle'));
  const dbNotFullyIdle = effectiveDbProbeState === 'active';
  const hasTrackedBg = Array.isArray(bgTasks) && bgTasks.length > 0;
  const hasMissingStopBg = Boolean(
    stopReasonMissing
    && (detachedBgWithoutNotice || effectiveDbProbeState === 'active' || effectiveDbProbeState === 'unreadable'),
  );
  return {
    stillWaiting: hasTrackedBg || hasMissingStopBg,
    effectiveDbProbeState,
    dbNotFullyIdle,
  };
}

function parseJsonSafe(raw, fallback = null) {
  if (typeof raw !== 'string' || !raw) return fallback;
  try {
    return JSON.parse(raw);
  } catch {
    return fallback;
  }
}

function makeError(code, message, details = null) {
  const err = new Error(message);
  err.code = code;
  if (details) err.details = details;
  return err;
}

function formatSessionRow(row) {
  if (!row) return null;
  return {
    sourceSessionId: row.source_session_id,
    nativeSessionId: row.native_session_id ?? row.source_session_id,
    engineKey: row.engine_key,
    accessMode: row.access_mode,
    ownerBrokerId: row.owner_broker_id ?? null,
    writerGeneration: row.writer_generation,
    phase: row.phase,
    activeRunId: row.active_run_id ?? null,
    activeOperationId: row.active_operation_id ?? null,
    activeEngineGeneration: row.active_engine_generation ?? null,
    activeWireId: row.active_wire_id ?? null,
    activeItemId: row.active_item_id ?? null,
    terminalKind: row.terminal_kind ?? null,
    terminalSource: row.terminal_source ?? null,
    cancelRequestedRunId: row.cancel_requested_run_id ?? null,
    cancelTargetEngineGeneration: row.cancel_target_engine_generation ?? null,
    cancelTargetWireId: row.cancel_target_wire_id ?? null,
    cancelState: row.cancel_state ?? null,
    autoDrainPaused: Boolean(row.auto_drain_paused),
    userPaused: Boolean(row.user_paused),
    pauseReason: row.pause_reason ?? null,
    steerTargetItemId: row.steer_target_item_id ?? null,
    backgroundTasks: parseJsonSafe(row.background_wait_json, []),
    detachedBgWithoutNotice: Boolean(row.detached_bg_without_notice),
    dbNotFullyIdle: Boolean(row.db_not_fully_idle),
    dbProbeState: row.db_probe_state ?? (row.db_not_fully_idle ? 'active' : null),
    bgObservationSeq: row.bg_observation_seq ?? 0,
    foregroundSettled: Boolean(row.foreground_settled),
    revision: row.revision,
    createdAt: row.created_at,
    updatedAt: row.updated_at,
  };
}

function formatQueueRow(row) {
  if (!row) return null;
  return {
    itemId: row.item_id,
    sourceSessionId: row.source_session_id,
    nativeSessionId: row.native_session_id ?? row.source_session_id,
    engineKey: row.engine_key,
    seq: row.seq,
    state: row.state,
    operationId: row.operation_id,
    payload: parseJsonSafe(row.payload_json, {}),
    version: row.version,
    preAdmissionRetries: row.pre_admission_retries ?? 0,
    errorCode: row.error_code ?? null,
    errorMessage: row.error_message ?? null,
    createdAt: row.created_at,
    updatedAt: row.updated_at,
  };
}

/**
 * Normalizes and validates queue payloads so persisted blocks and wire-dispatched blocks
 * are 100% identical (no silent dropping of top-level `attachments` or `images` at dispatch!).
 */
function normalizeAndValidatePayload(rawPayload, spoolDir = null) {
  const payload = rawPayload && typeof rawPayload === 'object' ? { ...rawPayload } : { prompt: [] };
  if (Array.isArray(payload.attachments) && payload.attachments.length > 0) {
    throw makeError(
      'UNSUPPORTED_PAYLOAD_ATTACHMENTS',
      'Top-level payload.attachments is not wire-dispatchable; encode sendable content in payload.prompt blocks.',
    );
  }
  let blocks;
  if (Array.isArray(payload.prompt)) {
    blocks = payload.prompt.map(b => (typeof b === 'string' ? { type: 'text', text: b } : b));
  } else if (typeof payload.prompt === 'string') {
    blocks = [{ type: 'text', text: payload.prompt }];
  } else if (typeof payload.text === 'string') {
    blocks = [{ type: 'text', text: payload.text }];
  } else {
    blocks = [];
  }
  if (Array.isArray(payload.images) && payload.images.length > 0) {
    for (const img of payload.images) {
      if (!img || typeof img !== 'object' || typeof img.mimeType !== 'string' || typeof img.data !== 'string') {
        throw makeError('INVALID_IMAGE_BLOCK', 'Every top-level image must include mimeType and base64 data.');
      }
      blocks.push({ type: 'image', mimeType: img.mimeType, data: img.data });
    }
    delete payload.images;
  }
  blocks = spillPromptBlocksToDisk(blocks, spoolDir);
  if (Array.isArray(payload.structuredInput)) {
    payload.structuredInput = scrubStructuredInputBase64(payload.structuredInput, spoolDir);
  }
  // P0-6: NEVER allow untrusted callers to inject arbitrary transcriptPath/exclusiveWriter via payload!
  // Source-machine Broker resolves them authoritatively from bound engine/session configuration.
  delete payload.transcriptPath;
  delete payload.exclusiveWriter;
  delete payload._brokerTranscriptPath;
  delete payload._brokerExclusiveWriter;
  payload.prompt = blocks;
  const metaBlocks = blocks.map(b => (
    b && typeof b === 'object' && b.type === 'image_ref'
      ? { type: 'image', mimeType: b.mimeType, data: b.sha256 || b.path }
      : b
  ));
  const { normalizedText, hasAttachments } = extractPromptMeta({ prompt: metaBlocks });
  payload.normalizedText = normalizedText;
  payload.hasAttachments = hasAttachments;
  return payload;
}

function isEvidenceReadError(ev) {
  return Boolean(ev && (ev.readError || ev.probeKind === 'read_error'));
}

function isEvidenceIncomplete(ev) {
  if (!ev) return false;
  if (ev.probeKind === 'incomplete' || ev.hasPartialTail === true) return true;
  // P0: A rotated/replaced transcript file or unproven watermark continuity means the original
  // file may hold this operation's receipt — NEVER treat it as verified absent!
  if (
    ev.rotated === true
    || ev.reason === 'rotated_file_requires_native_operation_id'
    || ev.reason === 'rotated_unnumbered_records_disqualified'
    || ev.reason === 'watermark_continuity_unproven'
  ) {
    return true;
  }
  return false;
}

/**
 * Single shared predicate for BOTH snapshot display (`canChooseResendOrSkip`) AND
 * `resolve_unverified` execution: ONLY completed evidence probes with ZERO attributable
 * receipt/output (`unverified`, `engine_exited_unverified`, `broker_tracking_lost`) and
 * neither read errors nor trailing partial JSONL lines (`incomplete`) qualify!
 */
function isEvidenceVerifiedAbsent(ev) {
  if (!ev || isEvidenceReadError(ev) || isEvidenceIncomplete(ev)) return false;
  const st = ev.verdict ?? ev.state ?? null;
  return st === 'unverified' || st === 'engine_exited_unverified' || st === 'broker_tracking_lost';
}

function readProcessStartToken(pid) {
  if (!Number.isInteger(pid) || pid <= 0) return null;
  if (process.platform === 'linux') {
    try {
      const stat = fs.readFileSync(`/proc/${pid}/stat`, 'utf8');
      const rparen = stat.lastIndexOf(')');
      if (rparen === -1) return null;
      // Fields after ') ' start at field 3 (state); field 22 (starttime) is index 19 (0-based).
      const rest = stat.slice(rparen + 2).trim().split(/\s+/);
      const starttime = rest[19];
      return starttime && /^\d+$/.test(starttime) ? `linux:${starttime}` : null;
    } catch {
      return null;
    }
  }
  if (process.platform === 'win32') {
    // P1-1: Windows immutable process start-time token (called once at Broker boot for self, and ONLY on
    // cross-process foreign lease verification — never on normal single-Broker hot path!).
    try {
      const out = execFileSync(
        'powershell.exe',
        ['-NoProfile', '-NonInteractive', '-Command', `(Get-Process -Id ${pid} -ErrorAction Stop).StartTime.ToFileTimeUtc()`],
        { encoding: 'utf8', timeout: 5000, windowsHide: true },
      ).trim();
      return /^\d+$/.test(out) ? `win32:${out}` : null;
    } catch {
      return null;
    }
  }
  return null;
}

function isBrokerProcessAlive(pid, expectedStartToken = null) {
  if (!Number.isInteger(pid) || pid <= 0) return false;
  if (pid === process.pid) return true;
  try {
    process.kill(pid, 0);
  } catch (err) {
    if (err?.code !== 'EPERM') return false;
  }
  // P1-1 / P1-3: Guard against OS PID reuse on BOTH Linux and Windows — verify immutable start-time token when recorded!
  if (
    typeof expectedStartToken === 'string'
    && expectedStartToken.length > 0
    && (process.platform === 'linux' || process.platform === 'win32')
  ) {
    const actualToken = readProcessStartToken(pid);
    if (actualToken !== null && actualToken !== expectedStartToken) {
      return false;
    }
  }
  return true;
}

const ENGINE_GEN_PID_RE = /^([1-9]\d*):(\d{13,})$/;

function probeOsProcessStartEpochMs(pid) {
  if (!Number.isInteger(pid) || pid <= 0) return null;
  if (process.platform === 'linux') {
    try {
      const statText = fs.readFileSync(`/proc/${pid}/stat`, 'utf8');
      const rparen = statText.lastIndexOf(')');
      if (rparen !== -1) {
        const procState = statText.slice(rparen + 2).trim().split(/\s+/)[0];
        if (procState === 'Z' || procState === 'X' || procState === 'x') return -1;
      }
      const st = fs.statSync(`/proc/${pid}`);
      return Number.isFinite(st.ctimeMs) ? st.ctimeMs : (Number.isFinite(st.mtimeMs) ? st.mtimeMs : null);
    } catch (err) {
      if (err?.code === 'ENOENT') return -1;
      return null;
    }
  }
  if (process.platform === 'win32') {
    const token = readProcessStartToken(pid);
    if (typeof token === 'string' && token.startsWith('win32:')) {
      try {
        const fileTime = BigInt(token.slice(6));
        return Number((fileTime - 116444736000000000n) / 10000n);
      } catch {
        return null;
      }
    }
  }
  return null;
}

function isManagedEngineGenerationDead(engineGeneration, liveEngineGenerations = null) {
  if (typeof engineGeneration !== 'string') return false;
  if (liveEngineGenerations instanceof Set && liveEngineGenerations.has(engineGeneration)) {
    return false;
  }
  const match = ENGINE_GEN_PID_RE.exec(engineGeneration);
  if (!match) return false;
  const pid = Number(match[1]);
  const startedAt = Number(match[2]);
  if (!Number.isInteger(pid) || pid <= 0 || !Number.isFinite(startedAt)) return false;
  if (pid === process.pid) return false;
  try {
    process.kill(pid, 0);
  } catch (err) {
    if (err?.code !== 'EPERM') return true;
  }
  const procStartMs = probeOsProcessStartEpochMs(pid);
  if (procStartMs === -1) return true;
  if (procStartMs !== null && Math.abs(procStartMs - startedAt) > 60_000) {
    return true;
  }
  return false;
}

/**
 * Single authoritative terminal decision function shared identically by:
 * 1. Live `onPromptSettled`
 * 2. `onEngineExited`
 * 3. `recoverOnBrokerStart` / `reconcileUnverifiedItem`
 */
export function resolveTerminalDecision({
  evState, // 'settled' | 'settled_oversized' | 'settled_unpersisted' | 'settled_oversized_unpersisted' | 'confirmed_received' | 'confirmed_not_sent' | 'engine_exited_unverified' | 'broker_tracking_lost' | 'legacy_unverified' | 'evidence_read_error' | null
  stopReason = null,
  stopReasonMissing = false,
  error = null,
  oversized = false,
  bgTasks = [],
  detachedBgWithoutNotice = false,
  dbNotFullyIdle = false,
  dbProbeState = null,
  cancelRequested = false,
  engineExited = false,
  autoDrainPaused = false,
}) {
  if (evState === 'evidence_read_error') {
    return { action: 'defer_read_error' };
  }

  const isSettled = evState === 'settled'
    || evState === 'settled_oversized'
    || evState === 'settled_unpersisted'
    || evState === 'settled_oversized_unpersisted';

  if (isSettled) {
    const isOversized = Boolean(oversized || evState === 'settled_oversized' || evState === 'settled_oversized_unpersisted');
    const isCancelled = stopReason === 'cancelled' || stopReason === 'canceled';
    const isError = isOversized || Boolean(error) || stopReason === 'error';

    if (isError) {
      return {
        action: 'terminal',
        itemOutcome: 'consumed',
        terminalKind: 'error',
        terminalSource: isOversized ? 'oversized_response' : 'engine_confirmed',
        pauseQueue: true,
        canAutoDrain: false,
      };
    }
    if (isCancelled) {
      return {
        action: 'terminal',
        itemOutcome: 'consumed',
        terminalKind: 'aborted',
        terminalSource: cancelRequested ? 'user_cancel_confirmed' : 'engine_confirmed',
        pauseQueue: true,
        canAutoDrain: false,
      };
    }

    const bgEval = evaluateBackgroundWait({
      stopReasonMissing,
      bgTasks,
      detachedBgWithoutNotice,
      dbProbeState,
      prevDbNotFullyIdle: dbNotFullyIdle,
    });
    if (bgEval.stillWaiting) {
      if (engineExited && bgEval.effectiveDbProbeState !== 'active') {
        return {
          action: 'terminal',
          itemOutcome: 'consumed',
          terminalKind: 'interrupted',
          terminalSource: 'broker_engine_exit',
          pauseQueue: true,
          canAutoDrain: false,
        };
      }
      return {
        action: 'waiting_background',
        itemOutcome: 'consumed',
        terminalKind: null,
        terminalSource: null,
        dbProbeState: bgEval.effectiveDbProbeState,
        dbNotFullyIdle: bgEval.dbNotFullyIdle,
        pauseQueue: Boolean(autoDrainPaused),
        canAutoDrain: false,
      };
    }

    return {
      action: 'terminal',
      itemOutcome: 'consumed',
      terminalKind: 'completed',
      terminalSource: 'engine_confirmed',
      pauseQueue: Boolean(autoDrainPaused),
      canAutoDrain: !autoDrainPaused && !engineExited,
    };
  }

  if (evState === 'confirmed_received') {
    // Delivery is proven, completion is NOT proven: NEVER fabricate `completed` or auto-drain!
    if (engineExited) {
      return {
        action: 'terminal',
        itemOutcome: 'consumed',
        terminalKind: 'interrupted',
        terminalSource: 'broker_engine_exit',
        pauseQueue: true,
        canAutoDrain: false,
      };
    }
    return {
      action: 'idle_paused',
      itemOutcome: 'consumed',
      terminalKind: null,
      terminalSource: null,
      pauseQueue: true,
      canAutoDrain: false,
    };
  }

  // Unverified (zero attributable evidence)
  const hasExit = Boolean(engineExited || evState === 'engine_exited_unverified');
  return {
    action: hasExit ? 'terminal' : 'idle_paused',
    itemOutcome: 'unverified',
    errorCode: evState === 'legacy_unverified'
      ? 'LEGACY_UNVERIFIED'
      : (hasExit ? 'ENGINE_EXITED_UNVERIFIED' : 'BROKER_TRACKING_LOST'),
    errorMessage: evState === 'legacy_unverified'
      ? '旧版本收据记录无法确认是否已写出到引擎；未自动重发'
      : (hasExit
        ? '引擎已退出，未留下可核验的投递记录；未自动重发'
        : 'Broker 失去该引擎请求的进程跟踪，且未找到可核验的投递记录；未自动重发'),
    terminalKind: hasExit ? 'interrupted' : null,
    terminalSource: hasExit ? 'broker_engine_exit' : null,
    pauseQueue: true,
    canAutoDrain: false,
  };
}

export function createSessionExecutor(
  dbPathOrHandle: string | object = ':memory:',
  options: Record<string, any> = {},
): SessionExecutor {
  const passedHandle = typeof dbPathOrHandle === 'object' && dbPathOrHandle !== null ? dbPathOrHandle : null;
  const dbPath: string | null = passedHandle ? null : String(dbPathOrHandle || ':memory:');
  const ownsDb = !passedHandle && !options.db;
  if (ownsDb && dbPath && dbPath !== ':memory:') {
    fs.mkdirSync(path.dirname(dbPath), { recursive: true });
  }
  const db = passedHandle || options.db || new DatabaseSync(dbPath || ':memory:');
  if (ownsDb) {
    db.exec('PRAGMA busy_timeout = 5000;');
    db.exec('PRAGMA foreign_keys = ON;');
    if (dbPath && dbPath !== ':memory:') {
      for (let attempt = 0; attempt < 8; attempt += 1) {
        try {
          db.exec('PRAGMA journal_mode = WAL;');
          db.exec('PRAGMA synchronous = FULL;');
          break;
        } catch (err) {
          const isBusy = err?.errcode === 5 || err?.errcode === 6 || /database is locked/i.test(String(err?.message || ''));
          if (!isBusy || attempt === 7) throw err;
          Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 15 * (attempt + 1));
        }
      }
    }
  }

  const brokerId = typeof options.brokerId === 'string' && options.brokerId.trim()
    ? options.brokerId.trim()
    : `broker:${process.pid}:${randomUUID()}`;
  const leaseTtlMs = Number.isFinite(options.leaseTtlMs) && options.leaseTtlMs >= 200
    ? Math.floor(options.leaseTtlMs)
    : DEFAULT_LEASE_TTL_MS;
  const platform = typeof options.platform === 'string' && options.platform ? options.platform : process.platform;
  const sampleProcessStartToken = typeof options.readProcessStartToken === 'function'
    ? options.readProcessStartToken
    : readProcessStartToken;
  const attachmentSpoolDir = options.attachmentSpoolDir !== undefined
    ? options.attachmentSpoolDir
    : (options.attachmentDir !== undefined
      ? options.attachmentDir
      : (dbPath && dbPath !== ':memory:'
        ? path.join(path.dirname(dbPath), 'executor-attachments')
        : path.join(process.env.TMPDIR || '/mnt/cache/data-cache', 'hapi-executor-attachments')));
  const returnErrorsAsValues = options.returnErrorsAsValues === true;

  const runInTx = (fn) => {
    db.exec('BEGIN IMMEDIATE;');
    try {
      const value = fn();
      db.exec('COMMIT;');
      return value;
    } catch (err) {
      try { db.exec('ROLLBACK;'); } catch {}
      throw err;
    }
  };

  const runInReadTx = (fn) => {
    db.exec('BEGIN DEFERRED;');
    try {
      const value = fn();
      db.exec('COMMIT;');
      return value;
    } catch (err) {
      try { db.exec('ROLLBACK;'); } catch {}
      throw err;
    }
  };

  runInTx(() => {
    db.exec(`
      CREATE TABLE IF NOT EXISTS executor_meta (
        key TEXT PRIMARY KEY,
        value TEXT NOT NULL
      );

      CREATE TABLE IF NOT EXISTS executor_broker_leases (
        broker_id TEXT PRIMARY KEY,
        pid INTEGER NOT NULL,
        process_start_token TEXT,
        started_at INTEGER NOT NULL,
        heartbeat_at INTEGER NOT NULL,
        expires_at INTEGER NOT NULL
      );

      CREATE TABLE IF NOT EXISTS executor_sessions (
        source_session_id TEXT PRIMARY KEY,
        engine_key TEXT NOT NULL,
        access_mode TEXT NOT NULL DEFAULT 'managed',
        owner_broker_id TEXT,
        writer_generation INTEGER NOT NULL DEFAULT 1,
        phase TEXT NOT NULL DEFAULT 'idle',
        active_run_id TEXT,
        active_operation_id TEXT,
        active_engine_generation TEXT,
        active_wire_id INTEGER,
        active_item_id TEXT,
        terminal_kind TEXT,
        terminal_source TEXT,
        cancel_requested_run_id TEXT,
        cancel_target_engine_generation TEXT,
        cancel_target_wire_id INTEGER,
        cancel_state TEXT,
        auto_drain_paused INTEGER NOT NULL DEFAULT 0,
        user_paused INTEGER NOT NULL DEFAULT 0,
        pause_reason TEXT,
        background_wait_json TEXT NOT NULL DEFAULT '[]',
        detached_bg_without_notice INTEGER NOT NULL DEFAULT 0,
        db_not_fully_idle INTEGER NOT NULL DEFAULT 0,
        db_probe_state TEXT,
        bg_observation_seq INTEGER NOT NULL DEFAULT 0,
        foreground_settled INTEGER NOT NULL DEFAULT 0,
        revision INTEGER NOT NULL DEFAULT 1,
        created_at INTEGER NOT NULL,
        updated_at INTEGER NOT NULL
      );

      CREATE TABLE IF NOT EXISTS executor_queue (
        item_id TEXT PRIMARY KEY,
        source_session_id TEXT NOT NULL,
        engine_key TEXT NOT NULL,
        seq INTEGER NOT NULL,
        state TEXT NOT NULL,
        operation_id TEXT NOT NULL UNIQUE,
        payload_json TEXT NOT NULL,
        version INTEGER NOT NULL DEFAULT 1,
        pre_admission_retries INTEGER NOT NULL DEFAULT 0,
        error_code TEXT,
        error_message TEXT,
        created_at INTEGER NOT NULL,
        updated_at INTEGER NOT NULL
      );

      CREATE TABLE IF NOT EXISTS executor_op_log (
        operation_id TEXT PRIMARY KEY,
        source_session_id TEXT NOT NULL,
        action TEXT NOT NULL,
        params_digest TEXT NOT NULL,
        result_json TEXT NOT NULL,
        created_at INTEGER NOT NULL
      );

      -- Immutable per-run terminal outcome ledger (P0-3 #3): prevents a subsequent run B's
      -- failure from EVER bleeding onto an earlier run A observed by another Broker!
      CREATE TABLE IF NOT EXISTS executor_run_outcomes (
        run_id TEXT PRIMARY KEY,
        source_session_id TEXT NOT NULL,
        operation_id TEXT,
        terminal_kind TEXT NOT NULL,
        terminal_source TEXT NOT NULL,
        revision INTEGER NOT NULL,
        settled_at INTEGER NOT NULL
      );

      CREATE INDEX IF NOT EXISTS idx_executor_queue_session_state_seq
        ON executor_queue (source_session_id, state, seq);

      -- Hard SQLite invariant: at most ONE active (reserved/dispatching) queue item per session!
      CREATE UNIQUE INDEX IF NOT EXISTS idx_executor_queue_single_active
        ON executor_queue (source_session_id)
        WHERE state IN ('reserved', 'dispatching');

      CREATE TABLE IF NOT EXISTS executor_operation_bindings (
        source_session_id TEXT NOT NULL,
        native_user_anchor TEXT NOT NULL,
        operation_id TEXT NOT NULL,
        created_at INTEGER NOT NULL,
        PRIMARY KEY (source_session_id, native_user_anchor)
      );
    `);

    // Forward-compatible migration for existing v1..v3 databases on Linux/Windows
    const existingCols = new Set(db.prepare('PRAGMA table_info(executor_sessions)').all().map(r => r.name));
    const additions = [
      ['native_session_id', 'TEXT'],
      ['owner_broker_id', 'TEXT'],
      ['cancel_target_engine_generation', 'TEXT'],
      ['cancel_target_wire_id', 'INTEGER'],
      ['cancel_state', 'TEXT'],
      ['bg_observation_seq', 'INTEGER NOT NULL DEFAULT 0'],
      ['db_probe_state', 'TEXT'],
      ['pause_reason', 'TEXT'],
      ['user_paused', 'INTEGER NOT NULL DEFAULT 0'],
      ['steer_target_item_id', 'TEXT'],
    ];
    const prevSchemaRow = db.prepare("SELECT value FROM executor_meta WHERE key = 'schema_version' LIMIT 1").get();
    const prevSchemaVersion = Number(prevSchemaRow?.value ?? 0);
    for (const [col, def] of additions) {
      if (!existingCols.has(col)) {
        db.exec(`ALTER TABLE executor_sessions ADD COLUMN ${col} ${def};`);
      }
    }
    if (prevSchemaVersion < 3) {
      // P1-2: Version-gated backfill preserves historical user pauses across BOTH v1->v3 AND Round6(v2)->v3 upgrades!
      db.exec(`
        UPDATE executor_sessions
        SET user_paused = 1
        WHERE user_paused = 0
          AND auto_drain_paused = 1
          AND (
            pause_reason = 'user_paused'
            OR (pause_reason IS NULL AND (terminal_kind IS NULL OR terminal_kind = 'completed'))
          );
      `);
    }
    // Broker-managed `antigravity-desktop` ACP workers support full queue drain, start, steer, and cancel;
    // migrate any historical rows previously stamped `external_desktop` back to `managed`.
    db.exec(`
      UPDATE executor_sessions
      SET access_mode = 'managed'
      WHERE engine_key = 'antigravity-desktop'
        AND access_mode = 'external_desktop';
    `);
    // Heal historical orphaned silent pauses where a completed turn left `auto_drain_paused = 1`
    // with `user_paused = 0` and `pause_reason IS NULL`, and backfill explicit `pause_reason`
    // for non-completed paused rows so the UI can always explain why a queue is paused.
    db.exec(`
      UPDATE executor_sessions
      SET auto_drain_paused = 0
      WHERE phase = 'terminal'
        AND terminal_kind = 'completed'
        AND auto_drain_paused = 1
        AND user_paused = 0
        AND pause_reason IS NULL;
      UPDATE executor_sessions
      SET pause_reason = CASE
        WHEN terminal_kind = 'aborted' THEN 'user_cancel'
        WHEN terminal_kind = 'error' THEN 'turn_error'
        WHEN terminal_kind = 'interrupted' THEN 'broker_engine_exit'
        WHEN user_paused = 1 THEN 'user_paused'
        ELSE 'paused'
      END
      WHERE auto_drain_paused = 1
        AND pause_reason IS NULL;
    `);
    const leaseCols = new Set(db.prepare('PRAGMA table_info(executor_broker_leases)').all().map(r => r.name));
    if (!leaseCols.has('process_start_token')) {
      db.exec('ALTER TABLE executor_broker_leases ADD COLUMN process_start_token TEXT;');
    }
    const queueCols = new Set(db.prepare('PRAGMA table_info(executor_queue)').all().map(r => r.name));
    if (!queueCols.has('pre_admission_retries')) {
      db.exec('ALTER TABLE executor_queue ADD COLUMN pre_admission_retries INTEGER NOT NULL DEFAULT 0;');
    }
    if (!queueCols.has('native_session_id')) {
      db.exec('ALTER TABLE executor_queue ADD COLUMN native_session_id TEXT;');
    }
    if (!queueCols.has('original_seq')) {
      db.exec('ALTER TABLE executor_queue ADD COLUMN original_seq INTEGER;');
    }
    if (!queueCols.has('sent_confirmed')) {
      db.exec('ALTER TABLE executor_queue ADD COLUMN sent_confirmed INTEGER NOT NULL DEFAULT 0;');
    }
    db.exec(`
      UPDATE executor_sessions
      SET native_session_id = CASE
        WHEN instr(source_session_id, ':') > 0 AND engine_key NOT IN ('antigravity', 'antigravity-desktop')
          THEN substr(source_session_id, instr(source_session_id, ':') + 1)
        ELSE source_session_id
      END
      WHERE native_session_id IS NULL;

      UPDATE executor_queue
      SET native_session_id = CASE
        WHEN instr(source_session_id, ':') > 0 AND engine_key NOT IN ('antigravity', 'antigravity-desktop')
          THEN substr(source_session_id, instr(source_session_id, ':') + 1)
        ELSE source_session_id
      END
      WHERE native_session_id IS NULL;

      CREATE INDEX IF NOT EXISTS idx_executor_sessions_native_sid
        ON executor_sessions (native_session_id);
    `);

    db.prepare('INSERT OR REPLACE INTO executor_meta (key, value) VALUES (?, ?)').run(
      'schema_version',
      String(EXECUTOR_SCHEMA_VERSION),
    );
  });

  let closed = false;
  let myProcessStartToken = sampleProcessStartToken(process.pid);
  let lastStartTokenRetryAt = myProcessStartToken ? Date.now() : 0;

  function ensureWriterTokenReady({ forceRetry = false } = {}) {
    if (platform !== 'win32') return true;
    if (typeof myProcessStartToken === 'string' && myProcessStartToken.length > 0) return true;
    const now = Date.now();
    if (forceRetry || (now - lastStartTokenRetryAt) >= 1000) {
      lastStartTokenRetryAt = now;
      myProcessStartToken = sampleProcessStartToken(process.pid);
    }
    return typeof myProcessStartToken === 'string' && myProcessStartToken.length > 0;
  }

  const stmtUpsertLease = db.prepare(`
    INSERT INTO executor_broker_leases (broker_id, pid, process_start_token, started_at, heartbeat_at, expires_at)
    VALUES (?, ?, ?, ?, ?, ?)
    ON CONFLICT(broker_id) DO UPDATE SET
      process_start_token = excluded.process_start_token,
      heartbeat_at = excluded.heartbeat_at,
      expires_at = excluded.expires_at
  `);
  const stmtDeleteLease = db.prepare('DELETE FROM executor_broker_leases WHERE broker_id = ?');
  const stmtGetLease = db.prepare('SELECT * FROM executor_broker_leases WHERE broker_id = ? LIMIT 1');

  const stmtGetSession = db.prepare('SELECT * FROM executor_sessions WHERE source_session_id = ? LIMIT 1');
  const stmtGetSessionsByNativeId = db.prepare('SELECT * FROM executor_sessions WHERE native_session_id = ? LIMIT 2');
  const stmtUpsertOperationBinding = db.prepare(`
    INSERT OR REPLACE INTO executor_operation_bindings (source_session_id, native_user_anchor, operation_id, created_at)
    VALUES (?, ?, ?, ?)
  `);
  const stmtListOperationBindings = db.prepare(`
    SELECT native_user_anchor, operation_id
    FROM executor_operation_bindings
    WHERE source_session_id = ?
    ORDER BY created_at ASC
  `);
  const stmtInsertSession = db.prepare(`
    INSERT INTO executor_sessions (
      source_session_id, native_session_id, engine_key, access_mode, owner_broker_id, writer_generation, phase,
      active_run_id, active_operation_id, active_engine_generation, active_wire_id, active_item_id,
      terminal_kind, terminal_source, cancel_requested_run_id, cancel_target_engine_generation,
      cancel_target_wire_id, cancel_state, auto_drain_paused,
      background_wait_json, detached_bg_without_notice, db_not_fully_idle, bg_observation_seq, foreground_settled,
      revision, created_at, updated_at
    ) VALUES (
      ?, ?, ?, ?, ?, 1, 'idle',
      NULL, NULL, NULL, NULL, NULL,
      NULL, NULL, NULL, NULL,
      NULL, NULL, 0,
      '[]', 0, 0, 0, 0,
      1, ?, ?
    )
  `);
  const stmtBumpWriterGen = db.prepare(`
    UPDATE executor_sessions
    SET owner_broker_id = ?,
        writer_generation = writer_generation + 1,
        engine_key = COALESCE(?, engine_key),
        access_mode = COALESCE(?, access_mode),
        revision = revision + 1,
        updated_at = ?
    WHERE source_session_id = ?
  `);
  const stmtBumpRevision = db.prepare('UPDATE executor_sessions SET revision = revision + 1, updated_at = ? WHERE source_session_id = ?');
  const stmtGetOpLog = db.prepare('SELECT * FROM executor_op_log WHERE operation_id = ? LIMIT 1');
  const stmtInsertOpLog = db.prepare(`
    INSERT INTO executor_op_log (operation_id, source_session_id, action, params_digest, result_json, created_at)
    VALUES (?, ?, ?, ?, ?, ?)
  `);
  const stmtMaxSeq = db.prepare('SELECT COALESCE(MAX(seq), 0) AS maxSeq FROM executor_queue WHERE source_session_id = ?');
  const stmtInsertQueue = db.prepare(`
    INSERT INTO executor_queue (
      item_id, source_session_id, native_session_id, engine_key, seq, state, operation_id,
      payload_json, version, error_code, error_message, created_at, updated_at
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 1, NULL, NULL, ?, ?)
  `);
  const stmtGetQueueItem = db.prepare('SELECT * FROM executor_queue WHERE item_id = ? LIMIT 1');
  const stmtGetQueueItemByOp = db.prepare('SELECT * FROM executor_queue WHERE operation_id = ? LIMIT 1');
  const stmtListVisibleQueue = db.prepare(`
    SELECT * FROM executor_queue
    WHERE source_session_id = ?
      AND state IN ('queued', 'reserved', 'dispatching', 'failed', 'unverified', 'confirmed_received')
    ORDER BY
      CASE state
        WHEN 'dispatching' THEN 0
        WHEN 'reserved' THEN 1
        WHEN 'confirmed_received' THEN 2
        WHEN 'unverified' THEN 3
        WHEN 'queued' THEN 4
        ELSE 5
      END ASC,
      seq ASC
  `);
  const stmtGetHeadQueued = db.prepare(`
    SELECT * FROM executor_queue
    WHERE source_session_id = ?
      AND state = 'queued'
    ORDER BY seq ASC
    LIMIT 1
  `);
  const stmtCountBlockingUnverified = db.prepare(`
    SELECT COUNT(*) AS cnt FROM executor_queue
    WHERE source_session_id = ?
      AND state IN ('unverified', 'confirmed_received')
  `);
  const stmtListBlockingUnverifiedBySession = db.prepare(`
    SELECT * FROM executor_queue
    WHERE source_session_id = ?
      AND state IN ('unverified', 'confirmed_received')
    ORDER BY seq ASC
  `);
  const stmtCountConfirmedReceived = db.prepare(`
    SELECT COUNT(*) AS cnt FROM executor_queue
    WHERE source_session_id = ?
      AND state = 'confirmed_received'
  `);
  const stmtCountActiveQueueItem = db.prepare(`
    SELECT COUNT(*) AS cnt FROM executor_queue
    WHERE source_session_id = ?
      AND state IN ('reserved', 'dispatching')
  `);
  const stmtReserveQueueItem = db.prepare(`
    UPDATE executor_queue
    SET state = 'reserved',
        version = version + 1,
        updated_at = ?
    WHERE item_id = ?
      AND state = 'queued'
      AND version = ?
  `);
  const stmtMarkQueueDispatchingCas = db.prepare(`
    UPDATE executor_queue
    SET state = 'dispatching',
        version = version + 1,
        updated_at = ?
    WHERE item_id = ?
      AND state = 'reserved'
      AND version = ?
  `);
  const stmtMarkQueueConsumed = db.prepare(`
    UPDATE executor_queue
    SET state = 'consumed',
        error_code = NULL,
        error_message = NULL,
        version = version + 1,
        updated_at = ?
    WHERE item_id = ?
      AND state IN ('reserved', 'dispatching', 'unverified', 'confirmed_received')
  `);
  const stmtMarkQueueStateCas = db.prepare(`
    UPDATE executor_queue
    SET state = ?,
        error_code = ?,
        error_message = ?,
        version = version + 1,
        updated_at = ?
    WHERE item_id = ?
      AND version = ?
  `);
  const stmtMarkQueuePreAdmitCas = db.prepare(`
    UPDATE executor_queue
    SET state = ?,
        error_code = ?,
        error_message = ?,
        pre_admission_retries = ?,
        version = version + 1,
        updated_at = ?
    WHERE item_id = ?
      AND version = ?
  `);
  const stmtUpdateSessionStartRun = db.prepare(`
    UPDATE executor_sessions
    SET phase = 'running',
        owner_broker_id = ?,
        writer_generation = writer_generation + 1,
        active_run_id = ?,
        active_operation_id = ?,
        active_engine_generation = NULL,
        active_wire_id = NULL,
        active_item_id = ?,
        terminal_kind = NULL,
        terminal_source = NULL,
        cancel_requested_run_id = NULL,
        cancel_target_engine_generation = NULL,
        cancel_target_wire_id = NULL,
        cancel_state = NULL,
        auto_drain_paused = CASE WHEN user_paused = 1 THEN 1 ELSE 0 END,
        pause_reason = CASE WHEN user_paused = 1 THEN 'user_paused' ELSE NULL END,
        background_wait_json = '[]',
        detached_bg_without_notice = 0,
        db_not_fully_idle = 0,
        db_probe_state = NULL,
        bg_observation_seq = 0,
        foreground_settled = 0,
        revision = revision + 1,
        updated_at = ?
    WHERE source_session_id = ?
      AND writer_generation = ?
  `);
  const stmtBindSessionDispatchCas = db.prepare(`
    UPDATE executor_sessions
    SET active_engine_generation = ?,
        active_wire_id = ?,
        revision = revision + 1,
        updated_at = ?
    WHERE source_session_id = ?
      AND owner_broker_id = ?
      AND writer_generation = ?
      AND active_run_id = ?
      AND active_item_id = ?
  `);
  const rawStmtSetSessionTerminalCas = db.prepare(`
    UPDATE executor_sessions
    SET phase = 'terminal',
        active_run_id = NULL,
        active_operation_id = NULL,
        active_engine_generation = NULL,
        active_wire_id = NULL,
        active_item_id = NULL,
        terminal_kind = ?,
        terminal_source = ?,
        cancel_requested_run_id = NULL,
        cancel_target_engine_generation = NULL,
        cancel_target_wire_id = NULL,
        cancel_state = ?,
        auto_drain_paused = ?,
        pause_reason = CASE
          WHEN ? = 0 THEN NULL
          WHEN pause_reason IS NOT NULL THEN pause_reason
          WHEN ? = 'aborted' THEN 'user_cancel'
          WHEN ? = 'error' THEN 'turn_error'
          WHEN ? = 'interrupted' THEN 'broker_engine_exit'
          ELSE 'paused'
        END,
        steer_target_item_id = NULL,
        background_wait_json = '[]',
        detached_bg_without_notice = 0,
        db_not_fully_idle = 0,
        db_probe_state = 'idle',
        foreground_settled = 1,
        revision = revision + 1,
        updated_at = ?
    WHERE source_session_id = ?
      AND writer_generation = ?
  `);
  const stmtRecordRunOutcome = db.prepare(`
    INSERT OR REPLACE INTO executor_run_outcomes (
      run_id, source_session_id, operation_id, terminal_kind, terminal_source, revision, settled_at
    ) VALUES (?, ?, ?, ?, ?, ?, ?)
  `);
  const stmtGetRunOutcome = db.prepare('SELECT * FROM executor_run_outcomes WHERE run_id = ? LIMIT 1');
  const stmtSetSessionTerminalCas = {
    run(terminalKind, terminalSource, cancelState, pauseFlag1, pauseFlag2, now, sourceSessionId, writerGeneration) {
      const pre = stmtGetSession.get(sourceSessionId);
      const res = rawStmtSetSessionTerminalCas.run(
        terminalKind,
        terminalSource,
        cancelState,
        pauseFlag1,
        pauseFlag2,
        terminalKind,
        terminalKind,
        terminalKind,
        now,
        sourceSessionId,
        writerGeneration,
      );
      if (Number(res.changes) === 1 && pre?.active_run_id) {
        stmtRecordRunOutcome.run(
          pre.active_run_id,
          sourceSessionId,
          pre.active_operation_id ?? null,
          terminalKind,
          terminalSource,
          (pre.revision ?? 0) + 1,
          now,
        );
      }
      return res;
    },
  };
  const stmtSetSessionIdleCas = db.prepare(`
    UPDATE executor_sessions
    SET phase = 'idle',
        active_run_id = NULL,
        active_operation_id = NULL,
        active_engine_generation = NULL,
        active_wire_id = NULL,
        active_item_id = NULL,
        cancel_requested_run_id = NULL,
        cancel_target_engine_generation = NULL,
        cancel_target_wire_id = NULL,
        cancel_state = NULL,
        auto_drain_paused = ?,
        pause_reason = ?,
        steer_target_item_id = NULL,
        revision = revision + 1,
        updated_at = ?
    WHERE source_session_id = ?
      AND writer_generation = ?
  `);
  const stmtSetSessionWaitingBgCas = db.prepare(`
    UPDATE executor_sessions
    SET phase = 'waiting_background',
        owner_broker_id = ?,
        active_engine_generation = ?,
        active_wire_id = ?,
        foreground_settled = 1,
        detached_bg_without_notice = ?,
        db_not_fully_idle = ?,
        db_probe_state = ?,
        revision = revision + 1,
        updated_at = ?
    WHERE source_session_id = ?
      AND writer_generation = ?
  `);
  const stmtSetSessionLateWaitingBg = db.prepare(`
    UPDATE executor_sessions
    SET phase = 'waiting_background',
        owner_broker_id = ?,
        writer_generation = writer_generation + 1,
        active_run_id = COALESCE(active_run_id, ?),
        active_operation_id = ?,
        active_engine_generation = NULL,
        active_wire_id = NULL,
        active_item_id = NULL,
        terminal_kind = NULL,
        terminal_source = NULL,
        auto_drain_paused = CASE WHEN user_paused = 1 THEN 1 ELSE 0 END,
        pause_reason = CASE WHEN user_paused = 1 THEN 'user_paused' ELSE NULL END,
        foreground_settled = 1,
        detached_bg_without_notice = ?,
        db_not_fully_idle = ?,
        db_probe_state = ?,
        revision = revision + 1,
        updated_at = ?
    WHERE source_session_id = ?
  `);
  const stmtUpdateSessionBgTasks = db.prepare(`
    UPDATE executor_sessions
    SET background_wait_json = ?,
        detached_bg_without_notice = ?,
        db_not_fully_idle = ?,
        bg_observation_seq = ?,
        revision = revision + 1,
        updated_at = ?
    WHERE source_session_id = ?
      AND active_run_id = ?
  `);
  const stmtUpdateSessionBgTasksSource = db.prepare(`
    UPDATE executor_sessions
    SET background_wait_json = ?,
        db_not_fully_idle = ?,
        db_probe_state = ?,
        revision = revision + 1,
        updated_at = ?
    WHERE source_session_id = ?
      AND active_run_id = ?
  `);
  const stmtSetAutoDrainPaused = db.prepare(`
    UPDATE executor_sessions
    SET auto_drain_paused = ?,
        user_paused = ?,
        pause_reason = CASE
          WHEN ? = 0 THEN NULL
          WHEN pause_reason IN ('unverified_head', 'confirmed_received_still_running') THEN pause_reason
          ELSE 'user_paused'
        END,
        steer_target_item_id = NULL,
        revision = revision + 1,
        updated_at = ?
    WHERE source_session_id = ?
  `);
  const stmtUpdateSessionLateReceiptOutcome = db.prepare(`
    UPDATE executor_sessions
    SET phase = CASE WHEN phase IN ('idle', 'terminal') THEN ?1 ELSE phase END,
        terminal_kind = ?2,
        terminal_source = ?3,
        auto_drain_paused = ?4,
        pause_reason = ?5,
        steer_target_item_id = NULL,
        background_wait_json = CASE WHEN ?1 = 'terminal' THEN '[]' ELSE background_wait_json END,
        detached_bg_without_notice = CASE WHEN ?1 = 'terminal' THEN 0 ELSE detached_bg_without_notice END,
        db_not_fully_idle = CASE WHEN ?1 = 'terminal' THEN 0 ELSE db_not_fully_idle END,
        db_probe_state = CASE WHEN ?1 = 'terminal' THEN 'idle' ELSE db_probe_state END,
        foreground_settled = CASE WHEN ?1 = 'terminal' THEN 1 ELSE foreground_settled END,
        revision = revision + 1,
        updated_at = ?6
    WHERE source_session_id = ?7
  `);
  const stmtSetCancelRequested = db.prepare(`
    UPDATE executor_sessions
    SET cancel_requested_run_id = ?,
        cancel_target_engine_generation = active_engine_generation,
        cancel_target_wire_id = active_wire_id,
        cancel_state = 'requested',
        auto_drain_paused = 1,
        pause_reason = CASE
          WHEN pause_reason IN ('unverified_head', 'confirmed_received_still_running') THEN pause_reason
          ELSE 'user_cancel'
        END,
        steer_target_item_id = NULL,
        revision = revision + 1,
        updated_at = ?
    WHERE source_session_id = ?
      AND active_run_id = ?
  `);
  const stmtSetCancelRequestedForSteer = db.prepare(`
    UPDATE executor_sessions
    SET cancel_requested_run_id = ?,
        cancel_target_engine_generation = active_engine_generation,
        cancel_target_wire_id = active_wire_id,
        cancel_state = 'requested',
        auto_drain_paused = 1,
        pause_reason = 'steer_resume_after_cancel',
        steer_target_item_id = ?,
        revision = revision + 1,
        updated_at = ?
    WHERE source_session_id = ?
      AND active_run_id = ?
  `);
  const stmtMarkCancelDispatchedCas = db.prepare(`
    UPDATE executor_sessions
    SET cancel_state = 'dispatched',
        revision = revision + 1,
        updated_at = ?
    WHERE source_session_id = ?
      AND active_run_id = ?
      AND cancel_state = 'requested'
      AND (cancel_target_engine_generation IS NULL OR cancel_target_engine_generation = ?)
      AND (cancel_target_wire_id IS NULL OR cancel_target_wire_id = ?)
  `);
  const stmtListActiveByGeneration = db.prepare(`
    SELECT * FROM executor_sessions
    WHERE active_engine_generation = ?
      AND phase IN ('running', 'waiting_background')
  `);
  const stmtListRecoverableSessions = db.prepare(`
    SELECT * FROM executor_sessions
    WHERE phase IN ('running', 'waiting_background')
       OR source_session_id IN (SELECT DISTINCT source_session_id FROM executor_queue WHERE state IN ('reserved', 'dispatching', 'unverified', 'confirmed_received'))
  `);
  const stmtListQueuedIdleByEngine = db.prepare(`
    SELECT * FROM executor_sessions
    WHERE engine_key = ?
      AND access_mode = 'managed'
      AND auto_drain_paused = 0
      AND phase IN ('idle', 'terminal')
      AND source_session_id IN (SELECT DISTINCT source_session_id FROM executor_queue WHERE state = 'queued')
  `);

  function registerOrRenewLease() {
    if (closed) return false;
    const now = Date.now();
    // P1-1: On Windows, fail-closed — NEVER publish a `null`-token writer lease that could be stolen after TTL!
    if (platform === 'win32') {
      if (!ensureWriterTokenReady()) return false;
    } else if (!myProcessStartToken && platform === 'linux' && (now - lastStartTokenRetryAt) >= 10_000) {
      lastStartTokenRetryAt = now;
      myProcessStartToken = sampleProcessStartToken(process.pid);
    }
    liveInProcessBrokerIds.add(brokerId);
    stmtUpsertLease.run(brokerId, process.pid, myProcessStartToken, now, now, now + leaseTtlMs);
    return true;
  }

  function releaseBrokerLease() {
    if (closed) return;
    liveInProcessBrokerIds.delete(brokerId);
    try { stmtDeleteLease.run(brokerId); } catch {}
  }

  function isOwnedByOtherLiveBrokerInTx(sess, now = Date.now()) {
    if (!sess?.owner_broker_id || sess.owner_broker_id === brokerId) return false;
    const lease = stmtGetLease.get(sess.owner_broker_id);
    if (!lease) return false;
    const holderPid = Number(lease.pid);
    // P1-1 / P1-3:
    // - Same-process Broker: check exact `liveInProcessBrokerIds` membership.
    // - Cross-process Broker WITH immutable `process_start_token` (Linux): verify PID + start-time token
    //   BEFORE TTL so a live paused Broker is NEVER stolen, while a dead/recycled PID is taken over immediately!
    // - Cross-process Broker WITHOUT `process_start_token` (Windows/macOS): require BOTH alive PID AND
    //   unexpired lease TTL so a recycled PID after TTL can NEVER permanently block takeover!
    if (Number.isInteger(holderPid) && holderPid > 0) {
      if (holderPid === process.pid) {
        return liveInProcessBrokerIds.has(sess.owner_broker_id);
      }
      if (typeof lease.process_start_token === 'string' && lease.process_start_token.length > 0) {
        return isBrokerProcessAlive(holderPid, lease.process_start_token);
      }
      return Number(lease.expires_at) > now && isBrokerProcessAlive(holderPid, null);
    }
    return Number(lease.expires_at) > now;
  }

  registerOrRenewLease();

  function resolveSessionKeyInDb(rawSessionId, engineKey = null) {
    const resolved = resolveExecutorSessionKey(rawSessionId, engineKey);
    if (!engineKey && resolved.sessionKey === rawSessionId && !stmtGetSession.get(rawSessionId)) {
      const matches = stmtGetSessionsByNativeId.all(rawSessionId);
      if (matches.length === 1) {
        const row = matches[0];
        return {
          sessionKey: row.source_session_id,
          nativeSessionId: row.native_session_id ?? rawSessionId,
          baseBackend: String(row.engine_key || 'antigravity').split(':')[0] || 'antigravity',
        };
      }
    }
    return resolved;
  }

  function ensureSessionInTx(rawSessionId, engineKey = 'antigravity', accessMode = 'managed') {
    const { sessionKey: sourceSessionId, nativeSessionId } = resolveExecutorSessionKey(rawSessionId, engineKey);
    let row = stmtGetSession.get(sourceSessionId);
    if (!row) {
      const now = Date.now();
      stmtInsertSession.run(sourceSessionId, nativeSessionId, String(engineKey || 'antigravity'), String(accessMode || 'managed'), brokerId, now, now);
      row = stmtGetSession.get(sourceSessionId);
    } else if (row.engine_key === 'antigravity-desktop' && row.access_mode === 'external_desktop' && accessMode === 'managed') {
      db.prepare(`UPDATE executor_sessions SET access_mode = 'managed', updated_at = ? WHERE source_session_id = ?`).run(Date.now(), sourceSessionId);
      row = stmtGetSession.get(sourceSessionId);
    }
    return row;
  }

  function checkOrReplayIdempotent(operationId, sourceSessionId, action, paramsForDigest) {
    if (typeof operationId !== 'string' || !operationId.trim()) {
      throw makeError('INVALID_OPERATION_ID', 'operationId is required');
    }
    const digest = computeInputDigest({ sourceSessionId, action, params: paramsForDigest });
    const existing = stmtGetOpLog.get(operationId);
    if (existing) {
      if (existing.source_session_id !== sourceSessionId || existing.action !== action || existing.params_digest !== digest) {
        throw makeError('OPERATION_ID_CONFLICT', `operationId ${operationId} already used for a different command or payload`);
      }
      return { replayed: true, digest, result: parseJsonSafe(existing.result_json, {}) };
    }
    return { replayed: false, digest, result: null };
  }

  function recordOpLog(operationId, sourceSessionId, action, digest, result) {
    stmtInsertOpLog.run(operationId, sourceSessionId, action, digest, JSON.stringify(result), Date.now());
  }

  /**
   * Attempts to reserve the head `queued` item for dispatch inside the caller's `BEGIN IMMEDIATE` tx.
   */
  function tryReserveHeadInTx(sourceSessionId, preferredItemId = null) {
    // P1-1: On Windows, refuse new writer reservation until immutable process start-time token is verified,
    // and ensure the verified lease row is committed inside the SAME transaction!
    if (!ensureWriterTokenReady({ forceRetry: true })) return null;
    if (platform === 'win32') registerOrRenewLease();
    const sess = stmtGetSession.get(sourceSessionId);
    if (!sess) return null;
    // P0-5: Single-writer live-owner fence directly inside head reservation — NEVER steal a live Broker's session
    // (including during its pre-admission retry window while phase is temporarily 'idle')!
    if (isOwnedByOtherLiveBrokerInTx(sess)) return null;
    if (sess.access_mode !== 'managed') return null;
    if (sess.auto_drain_paused) return null;
    if (sess.phase !== 'idle' && sess.phase !== 'terminal') return null;
    if (Number(stmtCountBlockingUnverified.get(sourceSessionId)?.cnt ?? 0) > 0) return null;
    if (Number(stmtCountActiveQueueItem.get(sourceSessionId)?.cnt ?? 0) > 0) return null;

    let head = null;
    if (typeof preferredItemId === 'string' && preferredItemId.length > 0) {
      const preferred = stmtGetQueueItem.get(preferredItemId);
      if (preferred && preferred.source_session_id === sourceSessionId && preferred.state === 'queued') {
        head = preferred;
      }
    }
    if (!head) {
      head = stmtGetHeadQueued.get(sourceSessionId);
    }
    if (!head) return null;

    const now = Date.now();
    const res = stmtReserveQueueItem.run(now, head.item_id, head.version);
    if (Number(res.changes) !== 1) return null;

    const runId = `run:${randomUUID()}`;
    const sessRes = stmtUpdateSessionStartRun.run(brokerId, runId, head.operation_id, head.item_id, now, sourceSessionId, sess.writer_generation);
    if (Number(sessRes.changes) !== 1) {
      throw makeError('CAS_CONFLICT', `Session ${sourceSessionId} writer_generation changed during head reservation`);
    }
    const updatedItem = formatQueueRow(stmtGetQueueItem.get(head.item_id));
    const updatedSession = formatSessionRow(stmtGetSession.get(sourceSessionId));
    return {
      runId,
      ownerBrokerId: brokerId,
      writerGeneration: updatedSession.writerGeneration,
      itemVersion: updatedItem.version,
      itemId: updatedItem.itemId,
      operationId: updatedItem.operationId,
      engineKey: updatedItem.engineKey,
      payload: updatedItem.payload,
      item: updatedItem,
      session: updatedSession,
    };
  }

  function acquireSessionOwnership({ sourceSessionId: rawSessionId, engineKey = 'antigravity', accessMode = 'managed' }) {
    const { sessionKey: sourceSessionId } = resolveExecutorSessionKey(rawSessionId, engineKey);
    return runInTx(() => {
      if (!ensureWriterTokenReady({ forceRetry: true })) {
        throw makeError('BROKER_IDENTITY_UNVERIFIED', 'Cannot acquire writer ownership without a verified Windows process start token');
      }
      registerOrRenewLease();
      const existing = stmtGetSession.get(sourceSessionId);
      if (existing && isOwnedByOtherLiveBrokerInTx(existing)) {
        throw makeError('SESSION_OWNED_BY_LIVE_BROKER', `Session ${sourceSessionId} is currently owned by live broker ${existing.owner_broker_id}`);
      }
      ensureSessionInTx(sourceSessionId, engineKey, accessMode);
      stmtBumpWriterGen.run(brokerId, engineKey, accessMode, Date.now(), sourceSessionId);
      return formatSessionRow(stmtGetSession.get(sourceSessionId));
    });
  }

  function enqueue({
    operationId,
    itemId = null,
    sourceSessionId: rawSourceSessionId = undefined,
    sessionId: aliasSessionId = undefined,
    engineKey = 'antigravity',
    accessMode = 'managed',
    payload,
    holdInQueue = false,
    canAutoDispatch = null,
  }) {
    const rawSessionId = rawSourceSessionId ?? aliasSessionId;
    const { sessionKey: sourceSessionId, nativeSessionId } = resolveExecutorSessionKey(rawSessionId, engineKey);
    const callerSuppliedItemId = typeof itemId === 'string' && itemId.trim() ? itemId.trim() : null;
    const normalizedPayload = normalizeAndValidatePayload(payload, attachmentSpoolDir);

    return runInTx(() => {
      registerOrRenewLease();
      // Digest ONLY caller-supplied intent (NEVER include auto-generated randomUUID itemId!)
      const idem = checkOrReplayIdempotent(operationId, sourceSessionId, 'enqueue', {
        ...(callerSuppliedItemId ? { itemId: callerSuppliedItemId } : {}),
        engineKey,
        accessMode,
        ...(holdInQueue ? { holdInQueue: true } : {}),
        payload: normalizedPayload,
      });
      if (idem.replayed) {
        const latestSess = formatSessionRow(stmtGetSession.get(sourceSessionId));
        const currentItem = formatQueueRow(stmtGetQueueItemByOp.get(operationId));
        return {
          ok: true,
          replayed: true,
          commandResult: idem.result,
          currentItem,
          item: currentItem ?? idem.result.item,
          revision: latestSess?.revision ?? idem.result.revision,
          accessMode: latestSess?.accessMode ?? idem.result.accessMode,
          reservedForDispatch: null, // Replay NEVER triggers a second dispatch!
          session: latestSess,
        };
      }

      const existingSess = stmtGetSession.get(sourceSessionId);
      if (existingSess && engineKey && existingSess.engine_key !== engineKey) {
        throw makeError('ENGINE_KEY_MISMATCH', `Session ${sourceSessionId} is bound to engine ${existingSess.engine_key}, not ${engineKey}`);
      }
      const sess = ensureSessionInTx(sourceSessionId, engineKey, accessMode);
      if (Number.isFinite(options.maxQueueDepth) && options.maxQueueDepth > 0) {
        const queuedCnt = Number(db.prepare("SELECT COUNT(*) AS cnt FROM executor_queue WHERE source_session_id = ? AND state = 'queued'").get(sourceSessionId)?.cnt ?? 0);
        const wouldStayQueued = holdInQueue
          || sess.phase === 'running'
          || sess.phase === 'waiting_background'
          || Boolean(sess.active_run_id)
          || queuedCnt > 0;
        if (wouldStayQueued && queuedCnt >= options.maxQueueDepth) {
          throw makeError('QUEUE_FULL', `Too many prompts are already queued for session ${sourceSessionId}`);
        }
      }
      const hadExistingQueued = Boolean(stmtGetHeadQueued.get(sourceSessionId));
      const effectiveItemId = callerSuppliedItemId || `q:${randomUUID()}`;
      const nextSeq = Number(stmtMaxSeq.get(sourceSessionId)?.maxSeq ?? 0) + 1;
      const now = Date.now();
      stmtInsertQueue.run(
        effectiveItemId,
        sourceSessionId,
        nativeSessionId,
        String(engineKey || sess.engine_key),
        nextSeq,
        'queued',
        operationId,
        JSON.stringify(normalizedPayload),
        now,
        now,
      );
      // Every visible queue mutation bumps session revision even if queued behind an active run!
      stmtBumpRevision.run(now, sourceSessionId);

      // If the session is idle/terminal with an empty queue and only auto-paused by a prior cancel/error/exit
      // (positive allowlist ONLY — NEVER silently clear explicit user_paused, confirmed_received_still_running,
      // broker_tracking_lost, or pre_admission_retry_exhausted!), clear the stale pause so this fresh prompt
      // dispatches immediately instead of stranding in `queued`.
      const AUTO_CLEARABLE_EMPTY_PAUSE_REASONS = new Set([
        'user_cancel',
        'turn_error',
        'broker_engine_exit',
        'paused',
      ]);
      if (
        !holdInQueue
        && !hadExistingQueued
        && sess.access_mode === 'managed'
        && (sess.phase === 'idle' || sess.phase === 'terminal')
        && sess.auto_drain_paused
        && !sess.user_paused
        && (sess.pause_reason == null || AUTO_CLEARABLE_EMPTY_PAUSE_REASONS.has(sess.pause_reason))
        && Number(stmtCountBlockingUnverified.get(sourceSessionId)?.cnt ?? 0) === 0
      ) {
        stmtSetAutoDrainPaused.run(0, 0, 0, now, sourceSessionId);
      }

      // Atomically reserve immediately if session is idle/terminal, managed, unpaused, owned by us (or unowned),
      // not explicitly staged (`holdInQueue`), AND authoritative source/wire liveness probe confirms no external turn is active.
      const allowDispatchNow = !holdInQueue && (
        typeof canAutoDispatch !== 'function'
        || canAutoDispatch(sourceSessionId, String(engineKey || sess.engine_key), nativeSessionId) !== false
      );
      const reserved = allowDispatchNow ? tryReserveHeadInTx(sourceSessionId) : null;
      const item = formatQueueRow(stmtGetQueueItem.get(effectiveItemId));
      const updatedSession = formatSessionRow(stmtGetSession.get(sourceSessionId));

      const commandResult = {
        ok: true,
        itemId: effectiveItemId,
        operationId,
        initialRevision: updatedSession.revision,
        accessMode: updatedSession.accessMode,
      };
      recordOpLog(operationId, sourceSessionId, 'enqueue', idem.digest, commandResult);
      return {
        ok: true,
        replayed: false,
        commandResult,
        currentItem: item,
        item,
        revision: updatedSession.revision,
        accessMode: updatedSession.accessMode,
        reservedForDispatch: reserved,
        session: updatedSession,
      };
    });
  }

  function seedLegacyUnverifiedItem({
    sourceSessionId: rawSourceSessionId = undefined,
    sessionId: aliasSessionId = undefined,
    engineKey = 'antigravity',
    accessMode = 'managed',
    itemId = null,
    operationId,
    payload,
    errorCode = 'LEGACY_UNVERIFIED',
    errorMessage = null,
  }) {
    const rawSessionId = rawSourceSessionId ?? aliasSessionId;
    const { sessionKey: sourceSessionId, nativeSessionId } = resolveExecutorSessionKey(rawSessionId, engineKey);
    if (typeof operationId !== 'string' || !operationId.trim()) {
      throw makeError('INVALID_OPERATION_ID', 'seedLegacyUnverifiedItem requires operationId');
    }
    const normalizedPayload = normalizeAndValidatePayload(payload, attachmentSpoolDir);
    return runInTx(() => {
      registerOrRenewLease();
      const existing = stmtGetQueueItemByOp.get(operationId);
      if (existing) {
        return {
          seeded: false,
          alreadyExists: true,
          item: formatQueueRow(existing),
          session: formatSessionRow(stmtGetSession.get(sourceSessionId)),
        };
      }
      const sess = ensureSessionInTx(sourceSessionId, engineKey, accessMode);
      const now = Date.now();
      const effectiveItemId = typeof itemId === 'string' && itemId.trim() ? itemId.trim() : `q:legacy:${randomUUID()}`;
      const minRow = db.prepare('SELECT MIN(seq) AS minSeq FROM executor_queue WHERE source_session_id = ?').get(sourceSessionId);
      const frontSeq = Number(minRow?.minSeq ?? 1) - 1;
      db.prepare(`
        INSERT INTO executor_queue (
          item_id, source_session_id, native_session_id, engine_key, seq, state, operation_id,
          payload_json, version, error_code, error_message, created_at, updated_at
        ) VALUES (?, ?, ?, ?, ?, 'unverified', ?, ?, 1, ?, ?, ?, ?)
      `).run(
        effectiveItemId,
        sourceSessionId,
        nativeSessionId,
        String(engineKey || sess.engine_key),
        frontSeq,
        operationId,
        JSON.stringify(normalizedPayload),
        errorCode,
        errorMessage || '旧内存队列在重启前处于未确认投递状态；未自动重发',
        now,
        now,
      );
      db.prepare(`
        UPDATE executor_sessions
        SET auto_drain_paused = 1,
            pause_reason = COALESCE(pause_reason, 'unverified_head'),
            revision = revision + 1,
            updated_at = ?
        WHERE source_session_id = ?
      `).run(now, sourceSessionId);
      return {
        seeded: true,
        alreadyExists: false,
        item: formatQueueRow(stmtGetQueueItem.get(effectiveItemId)),
        session: formatSessionRow(stmtGetSession.get(sourceSessionId)),
      };
    });
  }

  function bindNativeUserAnchor({
    sourceSessionId: rawSourceSessionId = undefined,
    sessionId: aliasSessionId = undefined,
    engineKey = null,
    nativeUserAnchor,
    operationId,
  }) {
    const rawSessionId = rawSourceSessionId ?? aliasSessionId;
    if (typeof nativeUserAnchor !== 'string' || !nativeUserAnchor.trim()) {
      throw makeError('INVALID_ANCHOR', 'nativeUserAnchor must be a non-empty string');
    }
    if (typeof operationId !== 'string' || !operationId.trim()) {
      throw makeError('INVALID_OPERATION_ID', 'operationId must be a non-empty string');
    }
    return runInTx(() => {
      const { sessionKey: sourceSessionId } = resolveSessionKeyInDb(rawSessionId, engineKey);
      stmtUpsertOperationBinding.run(sourceSessionId, nativeUserAnchor.trim(), operationId.trim(), Date.now());
      return { ok: true, sourceSessionId, nativeUserAnchor: nativeUserAnchor.trim(), operationId: operationId.trim() };
    });
  }

  function listNativeUserBindingsInTx(sourceSessionId) {
    const out = {};
    for (const row of stmtListOperationBindings.all(sourceSessionId)) {
      out[row.native_user_anchor] = row.operation_id;
    }
    return out;
  }

  function listNativeUserBindings(rawSessionId, engineKey = null) {
    const { sessionKey: sourceSessionId } = resolveSessionKeyInDb(rawSessionId, engineKey);
    return listNativeUserBindingsInTx(sourceSessionId);
  }

  /**
   * Unified single-writer admission for legacy Host direct `session/prompt` frames.
   * Ensures Host direct A -> Executor enqueue B is fenced in the exact same SQLite tables!
   */
  function claimDirectPrompt({
    sourceSessionId: rawSessionId,
    engineKey = 'antigravity',
    accessMode = 'managed',
    operationId,
    payload,
  }) {
    const { sessionKey: sourceSessionId, nativeSessionId } = resolveExecutorSessionKey(rawSessionId, engineKey);
    if (!operationId) {
      throw makeError('INVALID_DIRECT_PROMPT', 'sourceSessionId and operationId are required');
    }
    const normalizedPayload = normalizeAndValidatePayload(payload, attachmentSpoolDir);
    return runInTx(() => {
      if (!ensureWriterTokenReady({ forceRetry: true })) {
        const existingSess = stmtGetSession.get(sourceSessionId);
        return { outcome: 'conflict', code: 'BROKER_IDENTITY_UNVERIFIED', session: existingSess ? formatSessionRow(existingSess) : null };
      }
      registerOrRenewLease();
      const existingSess = stmtGetSession.get(sourceSessionId);
      if (existingSess && existingSess.engine_key !== engineKey) {
        return { outcome: 'conflict', code: 'ENGINE_KEY_MISMATCH', session: formatSessionRow(existingSess) };
      }
      const hasLiveWorkOrQueue = Boolean(
        existingSess && (
          existingSess.phase === 'running'
          || existingSess.phase === 'waiting_background'
          || Number(stmtCountActiveQueueItem.get(sourceSessionId)?.cnt ?? 0) > 0
          || Number(stmtCountBlockingUnverified.get(sourceSessionId)?.cnt ?? 0) > 0
          || Boolean(stmtGetHeadQueued.get(sourceSessionId))
        ),
      );
      if (existingSess && hasLiveWorkOrQueue && isOwnedByOtherLiveBrokerInTx(existingSess)) {
        const sameOp = existingSess.active_operation_id === operationId;
        return {
          outcome: 'conflict',
          code: sameOp ? 'OPERATION_ALREADY_DISPATCHED' : 'SESSION_OWNED_BY_LIVE_BROKER',
          session: formatSessionRow(existingSess),
        };
      }
      if (existingSess && (existingSess.phase === 'running' || existingSess.phase === 'waiting_background')) {
        if (existingSess.active_operation_id === operationId) {
          return {
            outcome: 'attach_existing',
            session: formatSessionRow(existingSess),
            item: existingSess.active_item_id ? formatQueueRow(stmtGetQueueItem.get(existingSess.active_item_id)) : null,
          };
        }
        return { outcome: 'conflict', code: 'SESSION_OWNED_BY_EXECUTOR', session: formatSessionRow(existingSess) };
      }
      if (Number(stmtCountActiveQueueItem.get(sourceSessionId)?.cnt ?? 0) > 0) {
        const existingItem = stmtGetQueueItemByOp.get(operationId);
        if (existingItem && (existingItem.state === 'reserved' || existingItem.state === 'dispatching')) {
          return { outcome: 'attach_existing', session: formatSessionRow(existingSess), item: formatQueueRow(existingItem) };
        }
        return { outcome: 'conflict', code: 'SESSION_OWNED_BY_EXECUTOR', session: formatSessionRow(existingSess) };
      }
      if (Number(stmtCountBlockingUnverified.get(sourceSessionId)?.cnt ?? 0) > 0) {
        if (
          existingSess?.pause_reason === 'confirmed_received_still_running'
          || Number(stmtCountConfirmedReceived.get(sourceSessionId)?.cnt ?? 0) > 0
        ) {
          return { outcome: 'conflict', code: 'CONFIRMED_RECEIVED_STILL_RUNNING', session: formatSessionRow(existingSess) };
        }
        return { outcome: 'conflict', code: 'UNVERIFIED_HEAD_BLOCKING', session: formatSessionRow(existingSess) };
      }

      // Check if this exact operationId already exists in queue (e.g., confirmed_not_sent retry!)
      const priorItem = stmtGetQueueItemByOp.get(operationId);
      const sess = ensureSessionInTx(sourceSessionId, engineKey, accessMode);
      const now = Date.now();
      let itemId;
      let createdRow = false;
      if (priorItem) {
        // P0-7: Enforce strict cross-entry immutable identity (session, engine, content digest)!
        const priorPayload = parseJsonSafe(priorItem.payload_json, {});
        const priorDigest = computeInputDigest({ prompt: priorPayload.prompt ?? [] });
        const nextDigest = computeInputDigest({ prompt: normalizedPayload.prompt ?? [] });
        if (
          priorItem.source_session_id !== sourceSessionId
          || priorItem.engine_key !== String(engineKey || sess.engine_key)
          || priorDigest !== nextDigest
        ) {
          throw makeError('OPERATION_ID_CONFLICT', `operationId ${operationId} conflicts with existing queue item binding`);
        }
        if (priorItem.state !== 'queued') {
          return { outcome: 'already_exists', item: formatQueueRow(priorItem), session: formatSessionRow(sess) };
        }
        // Only reserve an existing queued item if queue is NOT paused AND it is the FIFO head!
        const head = stmtGetHeadQueued.get(sourceSessionId);
        if (sess.auto_drain_paused || !head || head.item_id !== priorItem.item_id) {
          return { outcome: 'already_exists', item: formatQueueRow(priorItem), session: formatSessionRow(sess) };
        }
        itemId = priorItem.item_id;
        createdRow = false;
        const r = stmtReserveQueueItem.run(now, itemId, priorItem.version);
        if (Number(r.changes) !== 1) {
          return { outcome: 'conflict', code: 'CAS_CONFLICT', session: formatSessionRow(sess) };
        }
      } else {
        // P0-7: Direct `session/prompt` with a new operationId MUST NOT silently bypass a paused queue
        // or jump ahead of queued FIFO items! Only explicit resume/steer/priority_next may do so.
        const headQueued = stmtGetHeadQueued.get(sourceSessionId);
        if (sess.pause_reason === 'confirmed_received_still_running') {
          return { outcome: 'conflict', code: 'CONFIRMED_RECEIVED_STILL_RUNNING', session: formatSessionRow(sess) };
        }
        if (sess.auto_drain_paused && headQueued) {
          return { outcome: 'conflict', code: 'QUEUE_PAUSED', session: formatSessionRow(sess) };
        }
        if (headQueued) {
          return { outcome: 'conflict', code: 'QUEUE_NON_EMPTY', session: formatSessionRow(sess) };
        }
        itemId = `q:direct:${randomUUID()}`;
        createdRow = true;
        const nextSeq = Number(stmtMaxSeq.get(sourceSessionId)?.maxSeq ?? 0) + 1;
        stmtInsertQueue.run(
          itemId,
          sourceSessionId,
          nativeSessionId,
          String(engineKey || sess.engine_key),
          nextSeq,
          'reserved',
          operationId,
          JSON.stringify(normalizedPayload),
          now,
          now,
        );
      }

      const runId = `run:${randomUUID()}`;
      const sessRes = stmtUpdateSessionStartRun.run(brokerId, runId, operationId, itemId, now, sourceSessionId, sess.writer_generation);
      if (Number(sessRes.changes) !== 1) {
        throw makeError('CAS_CONFLICT', `Session ${sourceSessionId} changed during direct prompt reservation`);
      }
      const updatedItem = formatQueueRow(stmtGetQueueItem.get(itemId));
      const updatedSession = formatSessionRow(stmtGetSession.get(sourceSessionId));
      return {
        outcome: 'reserved',
        createdRow,
        reservation: {
          runId,
          ownerBrokerId: brokerId,
          writerGeneration: updatedSession.writerGeneration,
          itemVersion: updatedItem.version,
          item: updatedItem,
          session: updatedSession,
          createdRow,
        },
      };
    });
  }

  /**
   * SINGLE-TRANSACTION atomic dispatch barrier (eliminates the P0-5 2-store crash window!).
   * Atomically verifies owner/writer_generation/runId/itemVersion, executes P1 `prepareOperationInTx`
   * + `claimDispatchInTx`, and binds BOTH `executor_queue` (`dispatching`) AND `executor_sessions`
   * (`active_engine_generation`, `active_wire_id`) in ONE `BEGIN IMMEDIATE` transaction!
   */
  function claimAndBindDispatch({
    sourceSessionId: rawSourceSessionId = undefined,
    sessionId: aliasSessionId = undefined,
    itemId,
    runId,
    expectedWriterGeneration = undefined,
    expectedItemVersion = undefined,
    engineKey = null,
    engineGeneration,
    wireId,
    receiptStore = null,
    receiptPrepareArgs = null,
    expectedSessionEpoch = undefined,
    watermark = null,
    forceTaintTextClaim = false,
  }) {
    return runInTx(() => {
      registerOrRenewLease();
      const sourceSessionId = resolveSessionKeyInDb(rawSourceSessionId ?? aliasSessionId, engineKey).sessionKey;
      const sess = stmtGetSession.get(sourceSessionId);
      const item = stmtGetQueueItem.get(itemId);
      const effWriterGen = expectedWriterGeneration !== undefined ? expectedWriterGeneration : sess?.writer_generation;
      const effItemVer = expectedItemVersion !== undefined ? expectedItemVersion : item?.version;
      if (
        !sess
        || !item
        || sess.owner_broker_id !== brokerId
        || sess.writer_generation !== effWriterGen
        || sess.active_run_id !== runId
        || sess.active_item_id !== itemId
        || item.state !== 'reserved'
        || item.version !== effItemVer
      ) {
        return { ok: false, bound: false, reason: 'cas_mismatch', session: formatSessionRow(sess), item: formatQueueRow(item) };
      }

      let receiptOp = null;
      if (receiptStore && receiptPrepareArgs) {
        const prep = receiptStore.prepareOperationInTx(receiptPrepareArgs);
        const claim = receiptStore.claimDispatchInTx({
          operationId: receiptPrepareArgs.operationId,
          wireId,
          engineGeneration,
          watermark: !prep.created ? watermark : null,
          expectedSessionEpoch,
          forceTaintTextClaim,
        });
        if (claim.staleWatermarkEpoch) {
          // Throwing rolls back any prepare insert so retry starts completely clean!
          throw makeError('STALE_WATERMARK_EPOCH', 'Session epoch advanced during watermark capture', { currentEpoch: claim.currentEpoch });
        }
        if (!claim.won) {
          throw makeError('RECEIPT_ALREADY_CLAIMED', `Operation ${receiptPrepareArgs.operationId} already claimed`, { operation: claim.operation });
        }
        receiptOp = claim.operation;
      }

      const now = Date.now();
      const qRes = stmtMarkQueueDispatchingCas.run(now, itemId, effItemVer);
      if (Number(qRes.changes) !== 1) {
        throw makeError('CAS_CONFLICT', `Queue item ${itemId} changed before bind`);
      }
      const sRes = stmtBindSessionDispatchCas.run(
        String(engineGeneration || ''),
        wireId,
        now,
        sourceSessionId,
        brokerId,
        effWriterGen,
        runId,
        itemId,
      );
      if (Number(sRes.changes) !== 1) {
        throw makeError('CAS_CONFLICT', `Session ${sourceSessionId} changed before bind`);
      }

      return {
        ok: true,
        bound: true,
        receiptOperation: receiptOp,
        item: formatQueueRow(stmtGetQueueItem.get(itemId)),
        session: formatSessionRow(stmtGetSession.get(sourceSessionId)),
      };
    });
  }

  /**
   * Conditional CAS pre-write rollback ONLY (never touches `'dispatching'`).
   * Requires matching `(runId, expectedWriterGeneration, expectedItemVersion)`.
   */
  function releaseReservedBeforeWrite({
    sourceSessionId,
    itemId,
    runId = null,
    expectedWriterGeneration = null,
    expectedItemVersion = null,
    retryable = true,
    errorCode = null,
    errorMessage = null,
    removeItem = false,
    deleteDirectRow = false,
  }) {
    return runInTx(() => {
      const item = stmtGetQueueItem.get(itemId);
      const sess = stmtGetSession.get(sourceSessionId);
      if (!item || item.state !== 'reserved') {
        return { released: false, reason: 'not_reserved', item: formatQueueRow(item) };
      }
      if (expectedItemVersion !== null && item.version !== expectedItemVersion) {
        return { released: false, reason: 'item_version_mismatch', item: formatQueueRow(item) };
      }
      if (!sess || sess.active_item_id !== itemId) {
        return { released: false, reason: 'session_item_mismatch', item: formatQueueRow(item) };
      }
      if (runId !== null && sess.active_run_id !== runId) {
        return { released: false, reason: 'run_mismatch', item: formatQueueRow(item) };
      }
      if (expectedWriterGeneration !== null && sess.writer_generation !== expectedWriterGeneration) {
        return { released: false, reason: 'writer_generation_mismatch', item: formatQueueRow(item) };
      }
      const now = Date.now();
      if (deleteDirectRow) {
        // P1-4: Never-dispatched direct prompt failed pre-write -> DELETE queue row so retrying
        // the exact same operationId after transient DB recovery is not locked out!
        const delRes = db.prepare("DELETE FROM executor_queue WHERE item_id = ? AND state = 'reserved' AND version = ?").run(itemId, item.version);
        if (Number(delRes.changes) !== 1) {
          return { released: false, reason: 'queue_cas_failed', item: formatQueueRow(stmtGetQueueItem.get(itemId)) };
        }
      } else {
        const nextState = removeItem ? 'removed' : (retryable ? 'queued' : 'failed');
        const qRes = stmtMarkQueueStateCas.run(nextState, errorCode, errorMessage, now, itemId, item.version);
        if (Number(qRes.changes) !== 1) {
          return { released: false, reason: 'queue_cas_failed', item: formatQueueRow(stmtGetQueueItem.get(itemId)) };
        }
      }
      const sRes = stmtSetSessionIdleCas.run(sess.auto_drain_paused, sess.pause_reason ?? null, now, sourceSessionId, sess.writer_generation);
      if (Number(sRes.changes) !== 1) {
        throw makeError('CAS_CONFLICT', 'Session changed during pre-write release');
      }
      return {
        released: true,
        item: deleteDirectRow ? null : formatQueueRow(stmtGetQueueItem.get(itemId)),
        session: formatSessionRow(stmtGetSession.get(sourceSessionId)),
      };
    });
  }

  /**
   * SINGLE-TRANSACTION atomic pre-admission rejection rollback (`P1-3`, `P0-7`):
   * Updates BOTH P1 receipt (`in_flight -> confirmed_not_sent`) AND P2 queue/session
   * (`dispatching -> queued` or `failed` when retry budget exhausted, session `idle`) inside ONE `BEGIN IMMEDIATE` transaction!
   */
  function releaseOnPreAdmissionRejection({
    sourceSessionId,
    operationId,
    engineGeneration,
    wireId,
    receiptStore = null,
    errorCode = 'UPSTREAM_PROMPT_CANCELLING',
    deleteDirectRow = false,
    retryExhausted = false,
    maxPreAdmissionRetries = 5,
  }) {
    return runInTx(() => {
      const sess = stmtGetSession.get(sourceSessionId);
      if (!sess || sess.active_operation_id !== operationId || sess.active_engine_generation !== String(engineGeneration) || sess.active_wire_id !== wireId) {
        return { released: false };
      }
      if (receiptStore && typeof receiptStore.recordPreAdmissionRejectionInTx === 'function') {
        receiptStore.recordPreAdmissionRejectionInTx({
          operationId,
          engineGeneration: String(engineGeneration),
          wireId,
          errorCode,
        });
      }
      const item = sess.active_item_id ? stmtGetQueueItem.get(sess.active_item_id) : null;
      const now = Date.now();
      let pausedNext = sess.auto_drain_paused;
      let pauseReasonNext = sess.pause_reason ?? null;
      let nextRetries = 0;
      let exhausted = false;
      if (item && item.state === 'dispatching') {
        // P1-4: Persist pre-admission retry count inside the EXACT SAME SQLite transaction
        // so the retry budget is strictly enforced across Broker restarts!
        nextRetries = Number(item.pre_admission_retries ?? 0) + 1;
        exhausted = !deleteDirectRow && (Boolean(retryExhausted) || nextRetries > maxPreAdmissionRetries);
        if (deleteDirectRow) {
          db.prepare("DELETE FROM executor_queue WHERE item_id = ? AND state = 'dispatching' AND version = ?").run(item.item_id, item.version);
        } else if (exhausted) {
          stmtMarkQueuePreAdmitCas.run('failed', 'PRE_ADMISSION_RETRY_EXHAUSTED', 'Upstream repeatedly rejected prompt during cancellation; paused after max retries', nextRetries, now, item.item_id, item.version);
          pausedNext = 1;
          pauseReasonNext = 'pre_admission_retry_exhausted';
        } else {
          stmtMarkQueuePreAdmitCas.run('queued', null, null, nextRetries, now, item.item_id, item.version);
        }
      }
      stmtSetSessionIdleCas.run(pausedNext, pauseReasonNext, now, sourceSessionId, sess.writer_generation);
      const updatedSess = stmtGetSession.get(sourceSessionId);
      if (exhausted && sess.active_run_id) {
        // P0 #3B: Record durable terminal outcome when pre-admission retries exhaust so foreign-Broker
        // watchers AND reconnecting Hosts observe `error / pre_admission_retry_exhausted` and clear `running`!
        stmtRecordRunOutcome.run(
          sess.active_run_id,
          sourceSessionId,
          item?.operation_id ?? operationId ?? null,
          'error',
          'pre_admission_retry_exhausted',
          updatedSess?.revision ?? (Number(sess.revision ?? 0) + 1),
          now,
        );
      }
      return {
        released: true,
        itemId: item?.item_id ?? null,
        retryCount: nextRetries,
        isQueuedItem: Boolean(item && !deleteDirectRow && !exhausted),
        retryExhausted: exhausted,
        session: formatSessionRow(updatedSess),
      };
    });
  }

  /**
   * Authoritative foreground prompt settlement handler using `resolveTerminalDecision`.
   * Accepts optional source-machine background probe (`observedBg`) collected right before settlement!
   */
  function onPromptSettled({
    sourceSessionId: rawSourceSessionId = undefined,
    sessionId: aliasSessionId = undefined,
    operationId = undefined,
    engineKey = null,
    engineGeneration = undefined,
    wireId = undefined,
    outcome = undefined,
    stopReason: rawStopReason = null,
    stopReasonMissing = false,
    errorCode = null,
    errorMessage = null,
    error: rawError = null,
    oversized = false,
    observedBg = null,
  }) {
    const stopReason = rawStopReason !== null
      ? rawStopReason
      : (outcome === 'completed' ? 'end_turn' : outcome === 'cancelled' ? 'cancelled' : outcome === 'failed' ? 'error' : null);
    const error = rawError !== null
      ? rawError
      : (outcome === 'failed' ? { code: errorCode || 'TURN_ERROR', message: errorMessage || 'Turn ended with an error.' } : null);
    return runInTx(() => {
      registerOrRenewLease();
      const sourceSessionId = resolveSessionKeyInDb(rawSourceSessionId ?? aliasSessionId, engineKey).sessionKey;
      const sess = stmtGetSession.get(sourceSessionId);
      if (!sess || (sess.phase !== 'running' && sess.phase !== 'waiting_background')) {
        return { ok: false, applied: false, alreadySettled: true, reason: 'no_active_run', nextReservedForDispatch: null };
      }
      const effectiveOperationId = operationId ?? sess.active_operation_id;
      if (sess.active_operation_id !== effectiveOperationId) {
        return { ok: false, applied: false, reason: 'operation_mismatch', nextReservedForDispatch: null };
      }
      if (sess.active_engine_generation && engineGeneration && sess.active_engine_generation !== engineGeneration) {
        return { ok: false, applied: false, reason: 'generation_mismatch', nextReservedForDispatch: null };
      }
      if (sess.active_wire_id !== null && typeof wireId === 'number' && sess.active_wire_id !== wireId) {
        return { ok: false, applied: false, reason: 'wire_mismatch', nextReservedForDispatch: null };
      }

      const now = Date.now();
      if (sess.active_item_id) {
        stmtMarkQueueConsumed.run(now, sess.active_item_id);
      }

      const bgTasks = probedTasks(sess, observedBg);
      const effectiveDetached = Boolean(sess.detached_bg_without_notice || observedBg?.detachedWithoutNotice);
      // P0-1 & P0-6: Keep tri-state `dbProbeState` ('idle' | 'active' | 'unreadable') distinct!
      // Never lie that engine reported active when DB was actually `'unreadable'`.
      const bgEval = evaluateBackgroundWait({
        stopReasonMissing,
        bgTasks,
        detachedBgWithoutNotice: effectiveDetached,
        dbProbeState: stopReasonMissing || observedBg?.trackedTasks?.length ? observedBg?.state : null,
        prevDbNotFullyIdle: Boolean(sess.db_not_fully_idle || (stopReasonMissing && (observedBg?.dbNotFullyIdle || observedBg?.activeRun))),
        prevDbProbeState: sess.db_probe_state ?? null,
      });

      const decision = resolveTerminalDecision({
        evState: oversized ? 'settled_oversized' : 'settled',
        stopReason,
        stopReasonMissing,
        error,
        oversized,
        bgTasks,
        detachedBgWithoutNotice: effectiveDetached,
        dbNotFullyIdle: bgEval.dbNotFullyIdle,
        dbProbeState: bgEval.effectiveDbProbeState,
        cancelRequested: sess.cancel_requested_run_id === sess.active_run_id,
        engineExited: false,
        autoDrainPaused: Boolean(sess.auto_drain_paused),
      });

      const settledRunId = sess.active_run_id ?? null;
      if (decision.action === 'waiting_background') {
        stmtSetSessionWaitingBgCas.run(
          brokerId,
          sess.active_engine_generation ?? null,
          sess.active_wire_id ?? null,
          effectiveDetached ? 1 : 0,
          bgEval.dbNotFullyIdle ? 1 : 0,
          bgEval.effectiveDbProbeState,
          now,
          sourceSessionId,
          sess.writer_generation,
        );
        if (observedBg?.trackedTasks?.length) {
          stmtUpdateSessionBgTasksSource.run(JSON.stringify(bgTasks), bgEval.dbNotFullyIdle ? 1 : 0, bgEval.effectiveDbProbeState, now, sourceSessionId, settledRunId);
        }
        const waitingSess = formatSessionRow(stmtGetSession.get(sourceSessionId));
        return {
          ok: true,
          applied: true,
          settledRunId,
          waitingBackground: true,
          stopReasonMissing: Boolean(stopReasonMissing),
          dbProbeState: bgEval.effectiveDbProbeState,
          terminalKind: null,
          terminalSource: null,
          nextReservedForDispatch: null,
          revision: waitingSess?.revision ?? 0,
          session: waitingSess,
        };
      }

      const cancelFinalState = decision.terminalKind === 'aborted' && sess.cancel_requested_run_id === sess.active_run_id ? 'confirmed' : null;
      const steerResumeAfterCancel = sess.pause_reason === 'steer_resume_after_cancel'
        && (cancelFinalState === 'confirmed' || decision.terminalKind === 'completed');
      const steerTargetItemId = steerResumeAfterCancel ? (sess.steer_target_item_id ?? null) : null;
      const pauseFlag = steerResumeAfterCancel ? 0 : (decision.pauseQueue ? 1 : 0);
      stmtSetSessionTerminalCas.run(
        decision.terminalKind,
        decision.terminalSource,
        cancelFinalState,
        pauseFlag,
        pauseFlag,
        now,
        sourceSessionId,
        sess.writer_generation,
      );
      const updatedAfterTerminal = stmtGetSession.get(sourceSessionId);
      if (settledRunId) {
        stmtRecordRunOutcome.run(
          settledRunId,
          sourceSessionId,
          effectiveOperationId ?? null,
          decision.terminalKind,
          decision.terminalSource,
          updatedAfterTerminal?.revision ?? (Number(sess.revision ?? 0) + 1),
          now,
        );
      }
      const nextReserved = (decision.canAutoDrain || steerResumeAfterCancel)
        ? tryReserveHeadInTx(sourceSessionId, steerTargetItemId)
        : null;
      const finalSess = formatSessionRow(stmtGetSession.get(sourceSessionId));
      return {
        ok: true,
        applied: true,
        settledRunId,
        waitingBackground: false,
        terminalKind: decision.terminalKind,
        terminalSource: decision.terminalSource,
        nextReservedForDispatch: nextReserved,
        revision: finalSess?.revision ?? 0,
        session: finalSess,
      };
    });
  }

  /**
   * Ordered background task observation update (`P1-5`):
   * - Enforces monotonic `observationSeq` per `runId` (ignores stale/out-of-order observations).
   * - Distinguishes `undefined` (preserve existing value) from explicit `[]` / `false`.
   * - Only closes `waiting_background` on an explicit complete observation (`Array.isArray(tasks)`
   *   AND explicit booleans for `detachedWithoutNotice` & `dbNotFullyIdle` all clear!).
   */
  function updateBackgroundTasks({
    sourceSessionId,
    runId,
    observationSeq = null,
    tasks = undefined,
    detachedWithoutNotice = undefined,
    dbNotFullyIdle = undefined,
    receiptStore = null,
    pendingExitedGenerations = null,
  }) {
    return runInTx(() => {
      registerOrRenewLease();
      const sess = stmtGetSession.get(sourceSessionId);
      if (!sess || !sess.active_run_id || sess.active_run_id !== runId) {
        return { applied: false, reason: 'run_mismatch', nextReservedForDispatch: null };
      }
      // P0 #2: Strict owner fence matching `onSourceBackgroundObserved` — NEVER allow a second Broker
      // sharing SQLite to clear or complete another Broker's active `waiting_background` run!
      if (sess.owner_broker_id !== brokerId) {
        return { applied: false, reason: 'owned_by_other_broker', nextReservedForDispatch: null };
      }
      if (!Number.isInteger(observationSeq) || observationSeq <= 0) {
        throw makeError('OBSERVATION_SEQ_REQUIRED', 'updateBackgroundTasks requires a positive integer observationSeq');
      }
      const nextSeq = observationSeq;
      if (nextSeq <= sess.bg_observation_seq) {
        return { applied: false, reason: 'stale_observation_seq', currentSeq: sess.bg_observation_seq, nextReservedForDispatch: null };
      }

      const prevTasks = parseJsonSafe(sess.background_wait_json, []);
      const hasExplicitTasks = Array.isArray(tasks);
      const hasExplicitDetached = typeof detachedWithoutNotice === 'boolean';
      const hasExplicitDb = typeof dbNotFullyIdle === 'boolean';

      // P0-2: Source-machine `db_probe_state` ('active' | 'unreadable') is authoritative and CANNOT be cleared
      // by caller-supplied `executor_bg_update(dbNotFullyIdle: false)`! Only source-machine `onSourceBackgroundObserved`
      // clears source DB active/unreadable state.
      const sourceDbBlocksClose = sess.db_probe_state === 'active' || sess.db_probe_state === 'unreadable';
      const nextTasks = hasExplicitTasks
        ? sourceTasks(tasks.map(({source, ...task}) => task), prevTasks.filter(task => task.source === 'broker'))
        : prevTasks;
      const nextDetached = hasExplicitDetached ? detachedWithoutNotice : Boolean(sess.detached_bg_without_notice);
      const nextDb = sourceDbBlocksClose
        ? (sess.db_probe_state === 'active')
        : (hasExplicitDb ? dbNotFullyIdle : Boolean(sess.db_not_fully_idle));
      const now = Date.now();

      stmtUpdateSessionBgTasks.run(
        JSON.stringify(nextTasks),
        nextDetached ? 1 : 0,
        nextDb ? 1 : 0,
        nextSeq,
        now,
        sourceSessionId,
        runId,
      );

      // Only close waiting_background when the observation explicitly provides tasks AND all wait flags
      // (including authoritative source DB probe state!) are clear!
      const isCompleteClearObservation = hasExplicitTasks
        && nextTasks.length === 0
        && !nextDetached
        && !nextDb
        && !sourceDbBlocksClose
        && (hasExplicitDetached || !sess.detached_bg_without_notice)
        && (hasExplicitDb || !sess.db_not_fully_idle);

      if (sess.phase === 'waiting_background' && isCompleteClearObservation) {
        const settledOperationId = sess.active_operation_id ?? null;
        // P0 #2: Share the EXACT same engine-exit guard as `onSourceBackgroundObserved`!
        // Never turn a dead engine's run into `completed` or drain B on a late `tasks: []` clear!
        if (sess.active_engine_generation && pendingExitedGenerations instanceof Set && pendingExitedGenerations.has(sess.active_engine_generation)) {
          return {
            applied: true,
            observationSeq: nextSeq,
            completedAfterWait: false,
            reason: 'engine_exit_pending_persist',
            nextReservedForDispatch: null,
            session: formatSessionRow(stmtGetSession.get(sourceSessionId)),
          };
        }
        let exitRow = null;
        if (sess.active_engine_generation && receiptStore) {
          try {
            exitRow = receiptStore.getEngineExit(sess.active_engine_generation);
          } catch {
            return {
              applied: true,
              observationSeq: nextSeq,
              completedAfterWait: false,
              reason: 'engine_exit_read_error',
              nextReservedForDispatch: null,
              session: formatSessionRow(stmtGetSession.get(sourceSessionId)),
            };
          }
        }
        if (exitRow) {
          stmtSetSessionTerminalCas.run('interrupted', 'broker_engine_exit', null, 1, 1, now, sourceSessionId, sess.writer_generation);
          return {
            applied: true,
            observationSeq: nextSeq,
            completedAfterWait: true,
            settledOperationId,
            terminalKind: 'interrupted',
            terminalSource: 'broker_engine_exit',
            nextReservedForDispatch: null,
            session: formatSessionRow(stmtGetSession.get(sourceSessionId)),
          };
        }
        const pauseFlag = sess.auto_drain_paused ? 1 : 0;
        stmtSetSessionTerminalCas.run('completed', 'engine_confirmed', null, pauseFlag, pauseFlag, now, sourceSessionId, sess.writer_generation);
        const nextReserved = tryReserveHeadInTx(sourceSessionId);
        return {
          applied: true,
          observationSeq: nextSeq,
          completedAfterWait: true,
          settledOperationId,
          terminalKind: 'completed',
          terminalSource: 'engine_confirmed',
          nextReservedForDispatch: nextReserved,
          session: formatSessionRow(stmtGetSession.get(sourceSessionId)),
        };
      }
      return {
        applied: true,
        observationSeq: nextSeq,
        completedAfterWait: false,
        nextReservedForDispatch: null,
        session: formatSessionRow(stmtGetSession.get(sourceSessionId)),
      };
    });
  }

  function resolveConfirmedReceivedExitRow({
    engineGeneration,
    engineKey = 'antigravity',
    accessMode = 'managed',
    receiptStore = null,
    liveEngineGenerations = null,
    liveEngineGenerationsByKey = null,
  }) {
    if (!engineGeneration) return null;
    if (receiptStore) {
      try {
        const existing = receiptStore.getEngineExit(engineGeneration);
        if (existing) return existing;
      } catch {
        return null;
      }
    }
    if (accessMode === 'external_desktop') return null;
    const replacedByNewerLiveGen = Boolean(
      liveEngineGenerationsByKey instanceof Map
      && engineKey
      && liveEngineGenerationsByKey.has(engineKey)
      && liveEngineGenerationsByKey.get(engineKey) !== String(engineGeneration),
    );
    if (!replacedByNewerLiveGen && !isManagedEngineGenerationDead(engineGeneration, liveEngineGenerations)) return null;
    const match = ENGINE_GEN_PID_RE.exec(String(engineGeneration));
    const pid = match ? Number(match[1]) : null;
    const startedAt = match ? Number(match[2]) : null;
    // Return a synthesized dead-process exit descriptor for THIS confirmed_received item
    // without inserting a blanket `engine_exits` row that would prematurely interrupt sibling
    // `waiting_background` sessions being handed over to a successor Broker on graceful restart.
    return {
      engineGeneration: String(engineGeneration),
      engineKey: String(engineKey || 'antigravity'),
      pid,
      startedAt,
      code: null,
      signal: replacedByNewerLiveGen ? 'GENERATION_REPLACED' : 'PROCESS_GONE',
    };
  }

  function readLiveP1OperationInTx(operationId) {
    if (!operationId) return null;
    try {
      const row = db.prepare('SELECT state, engine_generation, wire_id, stop_reason, stop_reason_missing, error_code, result_json FROM operations WHERE operation_id = ? LIMIT 1').get(operationId);
      if (!row) return null;
      return {
        state: row.state,
        engineGeneration: row.engine_generation ?? null,
        wireId: row.wire_id ?? null,
        stopReason: row.stop_reason ?? null,
        stopReasonMissing: Boolean(row.stop_reason_missing),
        errorCode: row.error_code ?? null,
        result: parseJsonSafe(row.result_json, null),
      };
    } catch {
      return null;
    }
  }

  /**
   * Applies a single unified reconciliation decision inside an existing `BEGIN IMMEDIATE` tx
   * AFTER verifying the CAS snapshot matches the current DB rows.
   */
  function applyReconcileInTx({ snap, ev, exitRow, reserveReady, now }) {
    const sess = stmtGetSession.get(snap.sourceSessionId);
    if (!sess) return { outcome: 'skipped_missing', reserved: null };
    if (sess.writer_generation !== snap.writerGeneration) return { outcome: 'skipped_cas_writer_gen', reserved: null };
    if (isOwnedByOtherLiveBrokerInTx(sess, now)) return { outcome: 'skipped_other_live_broker', reserved: null };

    const item = snap.itemId ? stmtGetQueueItem.get(snap.itemId) : null;
    if (snap.itemId) {
      if (!item || item.version !== snap.itemVersion || item.state !== snap.itemState) {
        return { outcome: 'skipped_cas_item', reserved: null };
      }
    }

    if (isEvidenceReadError(ev)) {
      // Evidence read failure (`readError` OR `probeKind === 'read_error'`) MUST NOT be conflated with "no receipt / pre-write"!
      return { outcome: 'deferred_evidence_read_error', reserved: null };
    }

    let evState = ev?.verdict ?? ev?.state ?? null;
    let effectiveEv = ev;
    if (
      item
      && item.operation_id
      && (item.state === 'reserved' || item.state === 'dispatching' || item.state === 'unverified' || item.state === 'confirmed_received')
      && evState !== 'settled'
      && evState !== 'settled_oversized'
      && evState !== 'settled_unpersisted'
      && evState !== 'settled_oversized_unpersisted'
    ) {
      // P0-4: Same-TX P1 re-read inside `BEGIN IMMEDIATE` BEFORE BOTH `unverified/confirmed_received`
      // AND `reserved/dispatching` branches (including `onEngineExited`!) so a concurrent P1 settlement
      // is NEVER overwritten with `interrupted`!
      const freshP1 = readLiveP1OperationInTx(item.operation_id);
      if (freshP1 && (freshP1.state === 'settled' || freshP1.state === 'settled_oversized')) {
        if (freshP1.stopReasonMissing && !snap.sourceBgProbe) {
          return { outcome: 'deferred_fresh_p1_settlement_probe', reserved: null };
        }
        evState = freshP1.state;
        effectiveEv = freshP1;
      }
    }

    // Shared late-receipt decision helper (`P0-4`, `P0-5`, `P1-3`): applies the EXACT same `evaluateBackgroundWait` +
    // `resolveTerminalDecision` as live settlement, re-reads P1 inside `BEGIN IMMEDIATE` before ever marking
    // `interrupted`, and avoids redundant no-op writes/revision bumps!
    const applyLateReceiptInTx = (targetItem, targetSess, lateEvState, lateSrcEv, lateBgProbe, allowReserve, lateExitRow = null) => {
      let effectiveEvState = lateEvState;
      let effectiveSrcEv = lateSrcEv;
      if (effectiveEvState === 'confirmed_received') {
        const freshP1 = readLiveP1OperationInTx(targetItem.operation_id);
        if (freshP1 && (freshP1.state === 'settled' || freshP1.state === 'settled_oversized')) {
          if (freshP1.stopReasonMissing && !lateBgProbe) {
            return { outcome: 'deferred_fresh_p1_settlement_probe', terminalKind: null, waitingBackground: false, reserved: null };
          }
          effectiveEvState = freshP1.state;
          effectiveSrcEv = freshP1;
        }
      }
      if (effectiveEvState === 'confirmed_received') {
        if (lateExitRow) {
          // P0-4: Confirmed received + no P1 settlement inside TX + recorded engine exit -> honest `interrupted`!
          stmtMarkQueueConsumed.run(now, targetItem.item_id);
          stmtUpdateSessionLateReceiptOutcome.run('terminal', 'interrupted', 'broker_engine_exit', 1, 'interrupted', now, targetSess.source_session_id);
          return { outcome: 'unlocked_confirmed_received_engine_exited', terminalKind: 'interrupted', waitingBackground: false, reserved: null };
        }
        if (
          targetItem.state === 'confirmed_received'
          && targetSess.phase === 'idle'
          && Number(targetSess.auto_drain_paused) === 1
          && targetSess.pause_reason === 'confirmed_received_still_running'
        ) {
          return { outcome: 'still_confirmed_received', terminalKind: null, waitingBackground: false, reserved: null, unchanged: true };
        }
        if (targetItem.state !== 'confirmed_received') {
          stmtMarkQueueStateCas.run(
            'confirmed_received',
            'CONFIRMED_RECEIVED_STILL_RUNNING',
            '引擎已收到该请求但尚未返回结束结果，持续跟踪直至结算',
            now,
            targetItem.item_id,
            targetItem.version,
          );
        }
        stmtUpdateSessionLateReceiptOutcome.run('idle', null, null, 1, 'confirmed_received_still_running', now, targetSess.source_session_id);
        return { outcome: 'confirmed_received_pending_settlement', terminalKind: null, waitingBackground: false, reserved: null };
      }

      const lateStop = effectiveSrcEv?.stopReason ?? effectiveSrcEv?.result?.stopReason ?? effectiveSrcEv?.operation?.stopReason ?? null;
      const lateStopMissing = Boolean(effectiveSrcEv?.stopReasonMissing ?? effectiveSrcEv?.operation?.stopReasonMissing);
      const lateErr = effectiveSrcEv?.error ?? effectiveSrcEv?.result?.error ?? effectiveSrcEv?.operation?.result?.error ?? null;
      const isOversized = effectiveEvState === 'settled_oversized' || effectiveEvState === 'settled_oversized_unpersisted';
      const bgTasks = probedTasks(targetSess, lateBgProbe);
      const bgEval = evaluateBackgroundWait({
        stopReasonMissing: lateStopMissing,
        bgTasks,
        detachedBgWithoutNotice: Boolean(targetSess.detached_bg_without_notice),
        dbProbeState: lateBgProbe?.state ?? null,
        prevDbNotFullyIdle: Boolean(targetSess.db_not_fully_idle),
        prevDbProbeState: targetSess.db_probe_state ?? null,
      });
      const decision = resolveTerminalDecision({
        evState: effectiveEvState,
        stopReason: lateStop,
        stopReasonMissing: lateStopMissing,
        error: lateErr,
        oversized: isOversized,
        bgTasks,
        detachedBgWithoutNotice: Boolean(targetSess.detached_bg_without_notice),
        dbNotFullyIdle: bgEval.dbNotFullyIdle,
        dbProbeState: bgEval.effectiveDbProbeState,
        cancelRequested: false,
        engineExited: false,
        autoDrainPaused: false,
      });

      stmtMarkQueueConsumed.run(now, targetItem.item_id);
      if (decision.action === 'waiting_background') {
        stmtSetSessionLateWaitingBg.run(
          brokerId,
          `run:late:${randomUUID()}`,
          targetItem.operation_id,
          targetSess.detached_bg_without_notice ? 1 : 0,
          bgEval.dbNotFullyIdle ? 1 : 0,
          bgEval.effectiveDbProbeState,
          now,
          targetSess.source_session_id,
        );
        return { outcome: `unlocked_waiting_background_${effectiveEvState}`, terminalKind: null, waitingBackground: true, reserved: null };
      }

      const latePause = (decision.pauseQueue || Boolean(targetSess.user_paused)) ? 1 : 0;
      const latePauseReason = decision.pauseQueue
        ? decision.terminalKind
        : (targetSess.user_paused ? 'user_paused' : null);
      stmtUpdateSessionLateReceiptOutcome.run(
        'terminal',
        decision.terminalKind,
        decision.terminalSource,
        latePause,
        latePauseReason,
        now,
        targetSess.source_session_id,
      );
      const reserved = decision.canAutoDrain && !targetSess.user_paused && allowReserve
        ? tryReserveHeadInTx(targetSess.source_session_id)
        : null;
      return { outcome: `unlocked_unverified_${effectiveEvState}_${decision.terminalKind}`, terminalKind: decision.terminalKind, waitingBackground: false, reserved };
    };

    // Special case: already-unverified OR confirmed_received item receiving late positive P1 evidence (`P0-4`, `P0-5`)
    // OR an already confirmed_received item whose prior engine generation has exited/been replaced.
    if (item && (item.state === 'unverified' || item.state === 'confirmed_received')) {
      const isSettledEvidence = evState === 'settled'
        || evState === 'settled_oversized'
        || evState === 'settled_unpersisted'
        || evState === 'settled_oversized_unpersisted';
      if (
        isSettledEvidence
        || (evState === 'confirmed_received' && (item.state === 'unverified' || Boolean(exitRow)))
        || (item.state === 'confirmed_received' && Boolean(exitRow))
      ) {
        const lateEvState = isSettledEvidence ? evState : 'confirmed_received';
        const lateRes = applyLateReceiptInTx(item, sess, lateEvState, effectiveEv, snap.sourceBgProbe ?? null, reserveReady, exitRow);
        return { outcome: lateRes.outcome, reserved: lateRes.reserved };
      }
      return { outcome: item.state === 'confirmed_received' ? 'still_confirmed_received' : 'still_unverified', reserved: null };
    }

    if (item && (item.state === 'reserved' || item.state === 'dispatching')) {
      const guaranteedPreWrite = (evState === 'confirmed_not_sent' && effectiveEv?.canAutoDispatch !== false)
        || (item.state === 'reserved' && (evState === 'unknown_operation' || evState === 'not_found' || evState === 'prepared'));

      if (guaranteedPreWrite) {
        const qRes = stmtMarkQueueStateCas.run('queued', null, null, now, item.item_id, item.version);
        if (Number(qRes.changes) !== 1) return { outcome: 'skipped_cas_queue', reserved: null };
        if (exitRow) {
          stmtSetSessionTerminalCas.run('interrupted', 'broker_engine_exit', null, 1, 1, now, sess.source_session_id, sess.writer_generation);
          return { outcome: 'requeued_pre_write_after_exit', reserved: null };
        }
        stmtSetSessionIdleCas.run(sess.auto_drain_paused, sess.pause_reason ?? null, now, sess.source_session_id, sess.writer_generation);
        const reserved = reserveReady ? tryReserveHeadInTx(sess.source_session_id) : null;
        return { outcome: 'requeued_pre_write', reserved };
      }

      const bgTasks = probedTasks(sess, snap.sourceBgProbe);
      const stopReason = effectiveEv?.stopReason ?? effectiveEv?.result?.stopReason ?? effectiveEv?.operation?.stopReason ?? null;
      const stopReasonMissing = Boolean(effectiveEv?.stopReasonMissing ?? effectiveEv?.operation?.stopReasonMissing);
      // P0-1 / P0-2: Share the EXACT same source-DB-aware waiting decision during crash recovery!
      // If P1 settled with `stopReasonMissing` and Broker crashed BEFORE P2 saved `waiting_background`,
      // `snap.sourceBgProbe` catches active/unreadable DB and holds `waiting_background` instead of fabricating `completed`!
      const probedState = snap.sourceBgProbe?.state ?? null;
      const bgEval = evaluateBackgroundWait({
        stopReasonMissing,
        bgTasks,
        detachedBgWithoutNotice: Boolean(sess.detached_bg_without_notice),
        dbProbeState: probedState,
        prevDbNotFullyIdle: Boolean(sess.db_not_fully_idle),
        prevDbProbeState: sess.db_probe_state ?? null,
      });
      const decision = resolveTerminalDecision({
        evState,
        stopReason,
        stopReasonMissing,
        error: effectiveEv?.error ?? effectiveEv?.result?.error ?? effectiveEv?.operation?.result?.error ?? null,
        oversized: evState === 'settled_oversized' || evState === 'settled_oversized_unpersisted',
        bgTasks,
        detachedBgWithoutNotice: Boolean(sess.detached_bg_without_notice),
        dbNotFullyIdle: bgEval.dbNotFullyIdle,
        dbProbeState: bgEval.effectiveDbProbeState,
        cancelRequested: Boolean(sess.cancel_requested_run_id && sess.cancel_requested_run_id === sess.active_run_id),
        engineExited: Boolean(exitRow),
        autoDrainPaused: Boolean(sess.auto_drain_paused),
      });

      if (decision.action === 'defer_read_error') {
        return { outcome: 'deferred_evidence_read_error', reserved: null };
      }

      if (evState === 'confirmed_received' && decision.action === 'idle_paused') {
        // P0-5: Keep item recoverable in `'confirmed_received'` state so subsequent P1 settlement unlocks the session!
        stmtMarkQueueStateCas.run(
          'confirmed_received',
          'CONFIRMED_RECEIVED_STILL_RUNNING',
          '引擎已收到该请求但尚未返回结束结果，持续跟踪直至结算',
          now,
          item.item_id,
          item.version,
        );
      } else if (decision.itemOutcome === 'consumed') {
        stmtMarkQueueConsumed.run(now, item.item_id);
      } else if (decision.itemOutcome === 'unverified') {
        stmtMarkQueueStateCas.run('unverified', decision.errorCode, decision.errorMessage, now, item.item_id, item.version);
      }

      if (decision.action === 'waiting_background') {
        // P0-1: Take ownership (`owner_broker_id = brokerId`) and clear dead engine generation on cold takeover
        // so THIS Broker's periodic observer tracks `conversation_summaries.db` to completion!
        stmtSetSessionWaitingBgCas.run(
          brokerId,
          snap.engineGenerationAlive ? (sess.active_engine_generation ?? null) : null,
          snap.engineGenerationAlive ? (sess.active_wire_id ?? null) : null,
          sess.detached_bg_without_notice,
          bgEval.dbNotFullyIdle ? 1 : 0,
          bgEval.effectiveDbProbeState,
          now,
          sess.source_session_id,
          sess.writer_generation,
        );
        return { outcome: 'reconciled_waiting_background', reserved: null };
      }

      if (decision.action === 'terminal') {
        const cancelState = decision.terminalKind === 'aborted' && sess.cancel_requested_run_id === sess.active_run_id ? 'confirmed' : null;
        const steerResumeAfterCancel = cancelState === 'confirmed' && sess.pause_reason === 'steer_resume_after_cancel';
        const steerTargetItemId = steerResumeAfterCancel ? (sess.steer_target_item_id ?? null) : null;
        const pauseFlag = steerResumeAfterCancel ? 0 : (decision.pauseQueue ? 1 : 0);
        stmtSetSessionTerminalCas.run(
          decision.terminalKind,
          decision.terminalSource,
          cancelState,
          pauseFlag,
          pauseFlag,
          now,
          sess.source_session_id,
          sess.writer_generation,
        );
        const reserved = (decision.canAutoDrain || steerResumeAfterCancel) && reserveReady
          ? tryReserveHeadInTx(sess.source_session_id, steerTargetItemId)
          : null;
        return { outcome: `reconciled_${evState || 'unverified'}_${decision.terminalKind}`, reserved };
      }

      // idle_paused (no fabricated interrupted/completed!)
      const pauseReason = evState === 'confirmed_received' ? 'confirmed_received_still_running' : 'broker_tracking_lost';
      stmtSetSessionIdleCas.run(1, pauseReason, now, sess.source_session_id, sess.writer_generation);
      return { outcome: evState === 'confirmed_received' ? 'reconciled_confirmed_received' : 'broker_tracking_lost', reserved: null };
    }

    // Active session without active item (e.g., waiting_background after foreground wire settled!) (`P0-1`, `P0-2`)
    if (sess.phase === 'waiting_background' && !exitRow) {
      const bgTasks = probedTasks(sess, snap.sourceBgProbe);
      const effectiveProbeState = snap.sourceBgProbe?.state ?? null;
      const { remainingTasks } = verifyTrackedTasksStillAlive(bgTasks, { dbProbeState: effectiveProbeState ?? 'idle' });
      if (effectiveProbeState === 'idle' && !sess.detached_bg_without_notice && remainingTasks.length === 0) {
        const completedWaitingRun = {
          sourceSessionId: sess.source_session_id,
          engineKey: sess.engine_key,
          operationId: sess.active_operation_id ?? null,
          runId: sess.active_run_id ?? null,
          terminalKind: 'completed',
          terminalSource: 'engine_confirmed',
          revision: (sess.revision ?? 0) + 1,
        };
        const pauseFlag = sess.auto_drain_paused ? 1 : 0;
        stmtSetSessionTerminalCas.run('completed', 'engine_confirmed', null, pauseFlag, pauseFlag, now, sess.source_session_id, sess.writer_generation);
        const reserved = reserveReady && !sess.auto_drain_paused ? tryReserveHeadInTx(sess.source_session_id) : null;
        return { outcome: 'completed_waiting_background', reserved, completedWaitingRun };
      }
      // P0-1: Also adopt ownership when a tracked OS PID is STILL ALIVE (`remainingTasks.length > 0`)
      // even if `conversation_summaries.db` already reports `'idle'` and old engine generation is dead!
      if (
        remainingTasks.length > 0
        || Boolean(sess.detached_bg_without_notice)
        || snap.engineGenerationAlive
        || effectiveProbeState === 'active'
        || effectiveProbeState === 'unreadable'
      ) {
        if (sess.owner_broker_id !== brokerId || (!snap.engineGenerationAlive && sess.active_engine_generation)) {
          const nextState = effectiveProbeState ?? sess.db_probe_state ?? (sess.db_not_fully_idle ? 'active' : 'idle');
          stmtSetSessionWaitingBgCas.run(
            brokerId,
            snap.engineGenerationAlive ? (sess.active_engine_generation ?? null) : null,
            snap.engineGenerationAlive ? (sess.active_wire_id ?? null) : null,
            sess.detached_bg_without_notice,
            nextState === 'active' ? 1 : 0,
            nextState,
            now,
            sess.source_session_id,
            sess.writer_generation,
          );
          return { outcome: 'adopted_waiting_background', reserved: null };
        }
        return { outcome: 'preserved_waiting_background', reserved: null };
      }
    }
    if (sess.phase === 'running' || sess.phase === 'waiting_background') {
      if (exitRow) {
        stmtSetSessionTerminalCas.run('interrupted', 'broker_engine_exit', null, 1, 1, now, sess.source_session_id, sess.writer_generation);
        return { outcome: 'engine_exited', reserved: null };
      }
      stmtSetSessionIdleCas.run(1, 'broker_tracking_lost', now, sess.source_session_id, sess.writer_generation);
      return { outcome: 'broker_tracking_lost', reserved: null };
    }

    return { outcome: 'noop', reserved: null };
  }

  /**
   * Snapshot candidates + probe evidence OUTSIDE `BEGIN IMMEDIATE`, then commit via strict CAS!
   */
  function onEngineExited({
    engineGeneration,
    code = null,
    signal = null,
    resolveOperationState = null,
    isOperationConfirmedReceived = null,
    probeBackgroundForSession = null,
  }) {
    if (!engineGeneration) return [];
    if (!ensureWriterTokenReady({ forceRetry: true })) return [];
    const nowPre = Date.now();
    const candidates = stmtListActiveByGeneration.all(String(engineGeneration));
    const snapshots = [];

    for (const sess of candidates) {
      if (isOwnedByOtherLiveBrokerInTx(sess, nowPre)) continue;
      const item = sess.active_item_id ? stmtGetQueueItem.get(sess.active_item_id) : null;
      let ev = null;
      if (item && (item.state === 'reserved' || item.state === 'dispatching')) {
        if (typeof resolveOperationState === 'function') {
          try {
            ev = resolveOperationState(item.operation_id);
          } catch (err) {
            ev = { readError: true, error: err?.message || 'evidence_read_error' };
          }
        } else if (typeof isOperationConfirmedReceived === 'function') {
          ev = isOperationConfirmedReceived(item.operation_id) ? { verdict: 'confirmed_received' } : { verdict: 'engine_exited_unverified' };
        } else {
          ev = { verdict: 'engine_exited_unverified' };
        }
      }
      const sourceBgProbe = ev && typeof probeBackgroundForSession === 'function'
        ? (() => { try { return probeBackgroundForSession(sess.source_session_id, sess.engine_key); } catch { return { state: 'unreadable' }; } })()
        : null;
      snapshots.push({
        sourceSessionId: sess.source_session_id,
        engineKey: sess.engine_key,
        writerGeneration: sess.writer_generation,
        previousRunId: sess.active_run_id,
        previousOperationId: sess.active_operation_id ?? null,
        itemId: item?.item_id ?? null,
        itemVersion: item?.version ?? null,
        itemState: item?.state ?? null,
        sourceBgProbe,
        ev,
      });
    }

    const deferredSnaps = [];
    const affected = runInTx(() => {
      registerOrRenewLease();
      const now = Date.now();
      const list = [];
      for (const snap of snapshots) {
        const res = applyReconcileInTx({
          snap,
          ev: snap.ev,
          exitRow: { engineGeneration: String(engineGeneration), code, signal },
          reserveReady: false,
          now,
        });
        if (res.outcome === 'deferred_fresh_p1_settlement_probe') {
          deferredSnaps.push(snap);
        } else if (!res.outcome.startsWith('skipped_')) {
          list.push({
            sourceSessionId: snap.sourceSessionId,
            previousRunId: snap.previousRunId,
            previousOperationId: snap.previousOperationId,
            code,
            signal,
            outcome: res.outcome,
            session: formatSessionRow(stmtGetSession.get(snap.sourceSessionId)),
          });
        }
      }
      return list;
    });

    // P0-4: If P1 concurrently settled with `stopReasonMissing = 1` between outer read and TX,
    // probe source DB OUTSIDE TX now and immediately re-run reconciliation so `dispatching` never stalls!
    if (deferredSnaps.length > 0 && typeof probeBackgroundForSession === 'function') {
      for (const snap of deferredSnaps) {
        snap.sourceBgProbe = (() => {
          try { return probeBackgroundForSession(snap.sourceSessionId, snap.engineKey); } catch { return { state: 'unreadable' }; }
        })();
      }
      runInTx(() => {
        registerOrRenewLease();
        const now = Date.now();
        for (const snap of deferredSnaps) {
          const res = applyReconcileInTx({
            snap,
            ev: snap.ev,
            exitRow: { engineGeneration: String(engineGeneration), code, signal },
            reserveReady: false,
            now,
          });
          if (!res.outcome.startsWith('skipped_')) {
            affected.push({
              sourceSessionId: snap.sourceSessionId,
              previousRunId: snap.previousRunId,
              previousOperationId: snap.previousOperationId,
              code,
              signal,
              outcome: res.outcome,
              session: formatSessionRow(stmtGetSession.get(snap.sourceSessionId)),
            });
          }
        }
      });
    }

    return affected;
  }

  /**
   * Startup & on-demand reconciliation:
   * - Respects `executor_broker_leases`: NEVER steals or corrupts runs owned by another live Broker!
   * - Checks specific live wires (`liveWireKeys: Set<"${engineGen}:${wireId}">`) rather than blindly
   *   skipping an entire live engine generation (fixes P0-5 stuck-on-live-engine!).
   * - Also reconciles `'unverified'` items so late arriving P1 receipts automatically unlock them!
   * - Strictly CAS-guarded against `(writerGeneration, itemVersion, itemState)`.
   */
  function recoverOnBrokerStart({
    liveEngineGenerations = new Set(),
    liveEngineGenerationsByKey = null, // Optional Map<engineKey, engineGeneration>
    liveWireKeys = null, // Optional Set<`${engineGeneration}:${wireId}`>
    activeLoadRunIds = null, // Optional Set<runId> actively waiting on session/load
    pendingExitedGenerations = null, // Optional Set<engineGeneration> whose exit failed to persist
    receiptStore = null,
    resolveOperationState = null,
    probeBackgroundForSession = null,
    reserveReady = true,
  } = {}) {
    if (!ensureWriterTokenReady({ forceRetry: true })) {
      return { readyToDispatch: [], reconciled: [], completedWaitingRuns: [], deferredIdentity: true };
    }
    const nowPre = Date.now();
    const preSessions = stmtListRecoverableSessions.all();
    const snapshots = [];

    for (const sess of preSessions) {
      if (isOwnedByOtherLiveBrokerInTx(sess, nowPre)) continue;

      const gen = sess.active_engine_generation;
      if (!gen && sess.phase === 'running' && activeLoadRunIds instanceof Set && sess.active_run_id && activeLoadRunIds.has(sess.active_run_id)) {
        continue;
      }
      const engineGenerationAlive = Boolean(gen && liveEngineGenerations.has(gen));
      const wireKey = gen && sess.active_wire_id !== null ? `${gen}:${sess.active_wire_id}` : null;
      const isWireStillLive = liveWireKeys instanceof Set
        ? Boolean(wireKey && liveWireKeys.has(wireKey))
        : engineGenerationAlive;

      const activeItem = sess.active_item_id ? stmtGetQueueItem.get(sess.active_item_id) : null;
      const unverifiedItems = stmtListBlockingUnverifiedBySession.all(sess.source_session_id);

      let exitRow = null;
      let exitStatePendingOrUnreadable = false;
      if (gen && pendingExitedGenerations instanceof Set && pendingExitedGenerations.has(gen)) {
        // P0: Known engine exit has not persisted yet -> NEVER infer `completed` from `idle`!
        exitStatePendingOrUnreadable = true;
      } else if (gen && receiptStore) {
        try {
          exitRow = receiptStore.getEngineExit(gen);
        } catch {
          exitStatePendingOrUnreadable = true;
        }
      }
      if (exitStatePendingOrUnreadable) continue;

      const probeOp = (opId) => {
        if (typeof resolveOperationState === 'function') {
          try {
            return resolveOperationState(opId);
          } catch (err) {
            return { readError: true, error: err?.message || 'evidence_read_error' };
          }
        }
        if (receiptStore) {
          try {
            const op = receiptStore.getOperation(opId);
            return op ? { verdict: op.state, result: op.result?.result, error: op.result?.error, stopReason: op.stopReason, stopReasonMissing: op.stopReasonMissing, operation: op } : { verdict: 'unknown_operation' };
          } catch (err) {
            return { readError: true, error: err?.message || 'receipt_read_error' };
          }
        }
        return { verdict: 'unknown_operation' };
      };

      if (!isWireStillLive && (sess.phase === 'running' || sess.phase === 'waiting_background' || (activeItem && (activeItem.state === 'reserved' || activeItem.state === 'dispatching')))) {
        const ev = activeItem && (activeItem.state === 'reserved' || activeItem.state === 'dispatching')
          ? probeOp(activeItem.operation_id)
          : null;
        const evStatePre = ev?.verdict ?? ev?.state ?? null;
        const effectiveExitRow = exitRow || (
          evStatePre === 'confirmed_received'
            ? resolveConfirmedReceivedExitRow({
                engineGeneration: ev?.operation?.engineGeneration ?? gen,
                engineKey: sess.engine_key,
                accessMode: sess.access_mode,
                receiptStore,
                liveEngineGenerations,
                liveEngineGenerationsByKey,
              })
            : null
        );
        const shouldProbeSourceBg = typeof probeBackgroundForSession === 'function'
          && ((sess.phase === 'waiting_background' && !effectiveExitRow) || ev);
        const sourceBgProbe = shouldProbeSourceBg
          ? (() => { try { return probeBackgroundForSession(sess.source_session_id, sess.engine_key); } catch { return { state: 'unreadable' }; } })()
          : null;
        snapshots.push({
          sourceSessionId: sess.source_session_id,
          writerGeneration: sess.writer_generation,
          itemId: activeItem?.item_id ?? null,
          itemVersion: activeItem?.version ?? null,
          itemState: activeItem?.state ?? null,
          engineGenerationAlive,
          sourceBgProbe,
          ev,
          exitRow: effectiveExitRow,
        });
      }

      // Also probe any existing 'unverified' OR 'confirmed_received' items so late P1 receipts OR recorded/dead engine exits
      // can unlock them cleanly (`P0-4`, `P0-5`)!
      for (const uv of unverifiedItems) {
        const uvEv = probeOp(uv.operation_id);
        const uvEvState = uvEv?.verdict ?? uvEv?.state ?? null;
        const uvOpGen = uvEv?.operation?.engineGeneration
          ?? (receiptStore ? (() => { try { return receiptStore.getOperation(uv.operation_id)?.engineGeneration ?? null; } catch { return null; } })() : null);
        const uvExitRow = (uvEvState === 'confirmed_received' || uv.state === 'confirmed_received')
          ? resolveConfirmedReceivedExitRow({
              engineGeneration: uvOpGen ?? gen,
              engineKey: sess.engine_key,
              accessMode: sess.access_mode,
              receiptStore,
              liveEngineGenerations,
              liveEngineGenerationsByKey,
            })
          : (uvOpGen && receiptStore
              ? (() => { try { return receiptStore.getEngineExit(uvOpGen); } catch { return null; } })()
              : null);
        const uvBgProbe = uvEv && typeof probeBackgroundForSession === 'function'
          ? (() => { try { return probeBackgroundForSession(sess.source_session_id, sess.engine_key); } catch { return { state: 'unreadable' }; } })()
          : null;
        snapshots.push({
          sourceSessionId: sess.source_session_id,
          writerGeneration: sess.writer_generation,
          itemId: uv.item_id,
          itemVersion: uv.version,
          itemState: uv.state,
          engineGenerationAlive,
          sourceBgProbe: uvBgProbe,
          ev: uvEv,
          exitRow: uvExitRow,
        });
      }
    }

    return runInTx(() => {
      registerOrRenewLease();
      const now = Date.now();
      const readyToDispatch = [];
      const reconciled = [];
      const completedWaitingRuns = [];

      for (const snap of snapshots) {
        const res = applyReconcileInTx({ snap, ev: snap.ev, exitRow: snap.exitRow, reserveReady, now });
        if (res.reserved) readyToDispatch.push(res.reserved);
        if (res.completedWaitingRun) completedWaitingRuns.push(res.completedWaitingRun);
        if (!res.outcome.startsWith('skipped_') && res.outcome !== 'noop' && res.outcome !== 'still_unverified' && res.outcome !== 'preserved_waiting_background') {
          reconciled.push({ sourceSessionId: snap.sourceSessionId, itemId: snap.itemId, outcome: res.outcome });
        }
      }

      return { readyToDispatch, reconciled, completedWaitingRuns };
    });
  }

  /**
   * Lists `waiting_background` sessions currently owned by THIS broker for continuous source-machine observation (`P0-2`).
   */
  function listOwnedWaitingBackgroundSessions() {
    return db.prepare(`
      SELECT * FROM executor_sessions
      WHERE owner_broker_id = ?
        AND phase = 'waiting_background'
    `).all(brokerId).map(formatSessionRow);
  }

  /**
   * Source-machine periodic background observer callback (`P0-2`):
   * when `conversation_summaries.db` transitions `active -> idle` (with 0 Host clients online!),
   * atomically completes the `waiting_background` turn and reserves the next queued item!
   */
  function onSourceBackgroundObserved({ sourceSessionId, runId, probeState, trackedTasks, receiptStore = null, pendingExitedGenerations = null }) {
    return runInTx(() => {
      if (!ensureWriterTokenReady({ forceRetry: true })) {
        return { completed: false, reason: 'broker_identity_unverified', nextReservedForDispatch: null };
      }
      registerOrRenewLease();
      const sess = stmtGetSession.get(sourceSessionId);
      if (!sess || sess.phase !== 'waiting_background' || sess.active_run_id !== runId || sess.owner_broker_id !== brokerId) {
        return { completed: false, nextReservedForDispatch: null };
      }
      const now = Date.now();
      // P0: Persisted P1 engine exit record ALWAYS takes precedence over source DB `idle`!
      // And if an engine exit is pending persistence OR P1 exit lookup fails, preserve `waiting_background` (NEVER infer `completed`)!
      if (sess.active_engine_generation && pendingExitedGenerations instanceof Set && pendingExitedGenerations.has(sess.active_engine_generation)) {
        return { completed: false, reason: 'engine_exit_pending_persist', nextReservedForDispatch: null };
      }
      let exitRow = null;
      if (sess.active_engine_generation && receiptStore) {
        try {
          exitRow = receiptStore.getEngineExit(sess.active_engine_generation);
        } catch {
          return { completed: false, reason: 'engine_exit_read_error', nextReservedForDispatch: null };
        }
      }
      if (exitRow) {
        stmtSetSessionTerminalCas.run('interrupted', 'broker_engine_exit', null, 1, 1, now, sourceSessionId, sess.writer_generation);
        return {
          completed: true,
          terminalKind: 'interrupted',
          terminalSource: 'broker_engine_exit',
          nextReservedForDispatch: null,
          session: formatSessionRow(stmtGetSession.get(sourceSessionId)),
        };
      }
      const bgTasks = probedTasks(sess, {state:probeState, trackedTasks});
      if (probeState !== 'idle') {
        const nextDbActive = probeState === 'active' ? 1 : 0;
        const nextProbeState = probeState === 'active' || probeState === 'unreadable' ? probeState : (sess.db_probe_state ?? null);
        if (sess.db_probe_state !== nextProbeState || Number(sess.db_not_fully_idle) !== nextDbActive || JSON.stringify(bgTasks) !== sess.background_wait_json) {
          stmtUpdateSessionBgTasksSource.run(JSON.stringify(bgTasks), nextDbActive, nextProbeState, now, sourceSessionId, runId);
        }
        return { completed: false, nextReservedForDispatch: null };
      }
      // P0-2 / P1-5: When Antigravity's source `conversation_summaries.db` transitions to explicit `'idle'`,
      // verify any persisted tracked tasks on the source machine (OS PID liveness check for detached PIDs;
      // engine-managed conversation tasks are confirmed done by DB `'idle'`), so Host disconnect NEVER stalls the queue!
      const { remainingTasks } = verifyTrackedTasksStillAlive(bgTasks, { dbProbeState: 'idle' });
      if (remainingTasks.length > 0) {
        stmtUpdateSessionBgTasksSource.run(JSON.stringify(remainingTasks), 0, 'idle', now, sourceSessionId, runId);
        return { completed: false, nextReservedForDispatch: null };
      }
      const pauseFlag = sess.auto_drain_paused ? 1 : 0;
      stmtSetSessionTerminalCas.run('completed', 'engine_confirmed', null, pauseFlag, pauseFlag, now, sourceSessionId, sess.writer_generation);
      const nextReserved = !sess.auto_drain_paused ? tryReserveHeadInTx(sourceSessionId) : null;
      return {
        completed: true,
        terminalKind: 'completed',
        terminalSource: 'engine_confirmed',
        nextReservedForDispatch: nextReserved,
        session: formatSessionRow(stmtGetSession.get(sourceSessionId)),
      };
    });
  }

  /**
   * Wakes idle/terminal managed unpaused sessions for `engineKey` that have queued items ready
   * (called automatically when an engine spawns / becomes ready — fixes P1-1!).
   */
  function reserveReadyForEngine(engineKey, options = {}) {
    const resolvedEngineKey = String(engineKey || 'antigravity');
    const shouldDispatchSession = typeof options?.shouldDispatchSession === 'function'
      ? options.shouldDispatchSession
      : null;
    return runInTx(() => {
      registerOrRenewLease();
      const sessions = stmtListQueuedIdleByEngine.all(resolvedEngineKey);
      const ready = [];
      for (const sess of sessions) {
        if (shouldDispatchSession && shouldDispatchSession(sess.source_session_id, resolvedEngineKey) === false) {
          continue;
        }
        const r = tryReserveHeadInTx(sess.source_session_id);
        if (r) ready.push(r);
      }
      return ready;
    });
  }

  /**
   * Re-verifies a single `unverified` or `confirmed_received` queue item against P1 receipt evidence
   * (and recorded engine exit records) BEFORE allowing `resolve_unverified` or presenting it to a user!
   */
  function reconcileUnverifiedItem({
    sourceSessionId,
    itemId,
    resolveOperationState,
    probeBackgroundForSession = null,
    receiptStore = null,
    liveEngineGenerations = null,
    liveEngineGenerationsByKey = null,
    reserveReady = false,
  }) {
    const preItem = stmtGetQueueItem.get(itemId);
    if (!preItem || preItem.source_session_id !== sourceSessionId || (preItem.state !== 'unverified' && preItem.state !== 'confirmed_received')) {
      return { unlocked: false, item: formatQueueRow(preItem) };
    }
    let ev = null;
    if (typeof resolveOperationState === 'function') {
      try {
        ev = resolveOperationState(preItem.operation_id);
      } catch {
        return { unlocked: false, readError: true, item: formatQueueRow(preItem) };
      }
    }
    const evState = ev?.verdict ?? ev?.state ?? null;
    const preSess = stmtGetSession.get(sourceSessionId);
    const opGen = ev?.operation?.engineGeneration
      ?? (receiptStore ? (() => { try { return receiptStore.getOperation(preItem.operation_id)?.engineGeneration ?? null; } catch { return null; } })() : null)
      ?? preSess?.active_engine_generation
      ?? null;
    const isSettledEv = evState === 'settled'
      || evState === 'settled_oversized'
      || evState === 'settled_unpersisted'
      || evState === 'settled_oversized_unpersisted';
    const exitRow = (evState === 'confirmed_received' || (preItem.state === 'confirmed_received' && !isSettledEv && !isEvidenceReadError(ev)))
      ? resolveConfirmedReceivedExitRow({
          engineGeneration: opGen,
          engineKey: preSess?.engine_key ?? preItem.engine_key,
          accessMode: preSess?.access_mode ?? 'managed',
          receiptStore,
          liveEngineGenerations,
          liveEngineGenerationsByKey,
        })
      : null;
    if (
      !isSettledEv
      && evState !== 'confirmed_received'
      && !(preItem.state === 'confirmed_received' && Boolean(exitRow) && !isEvidenceReadError(ev))
    ) {
      const readErr = isEvidenceReadError(ev);
      const incomplete = isEvidenceIncomplete(ev);
      const verifiedAbsent = Boolean(
        preItem.state === 'unverified'
        && typeof resolveOperationState === 'function'
        && isEvidenceVerifiedAbsent(ev),
      );
      return {
        unlocked: false,
        readError: readErr,
        incomplete,
        verifiedAbsent,
        checkedVersion: preItem.version,
        verdict: evState,
        item: formatQueueRow(preItem),
      };
    }
    const normalizedEvState = isSettledEv ? evState : 'confirmed_received';
    const evStopMissing = Boolean(ev?.stopReasonMissing ?? ev?.operation?.stopReasonMissing);
    const bgProbe = ev && typeof probeBackgroundForSession === 'function'
      ? (() => { try { return probeBackgroundForSession(sourceSessionId, preItem.engine_key); } catch { return { state: 'unreadable' }; } })()
      : null;

    return runInTx(() => {
      const item = stmtGetQueueItem.get(itemId);
      const sess = stmtGetSession.get(sourceSessionId);
      if (!item || !sess || (item.state !== 'unverified' && item.state !== 'confirmed_received') || item.version !== preItem.version) {
        return { unlocked: false, item: formatQueueRow(item) };
      }
      // P1-1: Never take over ownership or mutate late-receipt sessions on Windows without a verified start token!
      if (!ensureWriterTokenReady({ forceRetry: true })) {
        return { unlocked: false, reason: 'broker_identity_unverified', item: formatQueueRow(item), session: formatSessionRow(sess) };
      }
      // P0-5: Live-owner fence — NEVER let a secondary Broker without ownership steal or mutate a live owner's item!
      if (isOwnedByOtherLiveBrokerInTx(sess)) {
        return { unlocked: false, reason: 'owned_by_other_live_broker', item: formatQueueRow(item), session: formatSessionRow(sess) };
      }
      if (platform === 'win32') registerOrRenewLease();
      const now = Date.now();
      let effectiveEvState = normalizedEvState;
      let effectiveEv = ev;
      let effectiveStopMissing = evStopMissing;
      if (effectiveEvState === 'confirmed_received') {
        // P0-4: Re-read P1 inside `BEGIN IMMEDIATE` BEFORE committing `interrupted`!
        const freshP1 = readLiveP1OperationInTx(item.operation_id);
        if (freshP1 && (freshP1.state === 'settled' || freshP1.state === 'settled_oversized')) {
          if (freshP1.stopReasonMissing && !bgProbe) {
            return {
              unlocked: false,
              retrySettlementProbe: true,
              verdict: freshP1.state,
              item: formatQueueRow(item),
              session: formatSessionRow(sess),
            };
          }
          effectiveEvState = freshP1.state;
          effectiveEv = freshP1;
          effectiveStopMissing = Boolean(freshP1.stopReasonMissing);
        }
      }
      if (effectiveEvState === 'confirmed_received') {
        if (exitRow) {
          // P0-4: Confirmed received + no P1 settlement inside TX + recorded engine exit -> honest `interrupted`!
          stmtMarkQueueConsumed.run(now, itemId);
          stmtUpdateSessionLateReceiptOutcome.run('terminal', 'interrupted', 'broker_engine_exit', 1, 'interrupted', now, sourceSessionId);
          return {
            unlocked: true,
            verdict: effectiveEvState,
            terminalKind: 'interrupted',
            engineExited: true,
            waitingBackground: false,
            nextReservedForDispatch: null,
            item: formatQueueRow(stmtGetQueueItem.get(itemId)),
            session: formatSessionRow(stmtGetSession.get(sourceSessionId)),
          };
        }
        // P1-3: Idempotent no-op when already persisted as `confirmed_received_still_running` (zero spurious revision bumps!).
        if (
          item.state === 'confirmed_received'
          && sess.phase === 'idle'
          && Number(sess.auto_drain_paused) === 1
          && sess.pause_reason === 'confirmed_received_still_running'
        ) {
          return {
            unlocked: false,
            unchanged: true,
            verdict: effectiveEvState,
            pendingSettlement: true,
            item: formatQueueRow(item),
            session: formatSessionRow(sess),
          };
        }
        if (item.state !== 'confirmed_received') {
          stmtMarkQueueStateCas.run(
            'confirmed_received',
            'CONFIRMED_RECEIVED_STILL_RUNNING',
            '引擎已收到该请求但尚未返回结束结果，持续跟踪直至结算',
            now,
            itemId,
            item.version,
          );
        }
        stmtUpdateSessionLateReceiptOutcome.run('idle', null, null, 1, 'confirmed_received_still_running', now, sourceSessionId);
        return { unlocked: true, verdict: effectiveEvState, pendingSettlement: true, item: formatQueueRow(stmtGetQueueItem.get(itemId)), session: formatSessionRow(stmtGetSession.get(sourceSessionId)) };
      }

      const lateStop = effectiveEv?.stopReason ?? effectiveEv?.result?.stopReason ?? effectiveEv?.operation?.stopReason ?? null;
      const lateErr = effectiveEv?.error ?? effectiveEv?.result?.error ?? effectiveEv?.operation?.result?.error ?? null;
      const isOversized = effectiveEvState === 'settled_oversized' || effectiveEvState === 'settled_oversized_unpersisted';
      const bgTasks = probedTasks(sess, bgProbe);
      const bgEval = evaluateBackgroundWait({
        stopReasonMissing: effectiveStopMissing,
        bgTasks,
        detachedBgWithoutNotice: Boolean(sess.detached_bg_without_notice),
        dbProbeState: bgProbe?.state ?? null,
        prevDbNotFullyIdle: Boolean(sess.db_not_fully_idle),
        prevDbProbeState: sess.db_probe_state ?? null,
      });
      const decision = resolveTerminalDecision({
        evState: effectiveEvState,
        stopReason: lateStop,
        stopReasonMissing: effectiveStopMissing,
        error: lateErr,
        oversized: isOversized,
        bgTasks,
        detachedBgWithoutNotice: Boolean(sess.detached_bg_without_notice),
        dbNotFullyIdle: bgEval.dbNotFullyIdle,
        dbProbeState: bgEval.effectiveDbProbeState,
        cancelRequested: false,
        engineExited: false,
        autoDrainPaused: false,
      });

      stmtMarkQueueConsumed.run(now, itemId);
      if (decision.action === 'waiting_background') {
        stmtSetSessionLateWaitingBg.run(
          brokerId,
          `run:late:${randomUUID()}`,
          item.operation_id,
          sess.detached_bg_without_notice ? 1 : 0,
          bgEval.dbNotFullyIdle ? 1 : 0,
          bgEval.effectiveDbProbeState,
          now,
          sourceSessionId,
        );
        return {
          unlocked: true,
          verdict: effectiveEvState,
          waitingBackground: true,
          nextReservedForDispatch: null,
          item: formatQueueRow(stmtGetQueueItem.get(itemId)),
          session: formatSessionRow(stmtGetSession.get(sourceSessionId)),
        };
      }
      const latePause = (decision.pauseQueue || Boolean(sess.user_paused)) ? 1 : 0;
      const latePauseReason = decision.pauseQueue
        ? decision.terminalKind
        : (sess.user_paused ? 'user_paused' : null);
      stmtUpdateSessionLateReceiptOutcome.run(
        'terminal',
        decision.terminalKind,
        decision.terminalSource,
        latePause,
        latePauseReason,
        now,
        sourceSessionId,
      );
      const nextReserved = decision.canAutoDrain && !sess.user_paused && reserveReady ? tryReserveHeadInTx(sourceSessionId) : null;
      return {
        unlocked: true,
        verdict: effectiveEvState,
        waitingBackground: false,
        terminalKind: decision.terminalKind,
        nextReservedForDispatch: nextReserved,
        item: formatQueueRow(stmtGetQueueItem.get(itemId)),
        session: formatSessionRow(stmtGetSession.get(sourceSessionId)),
      };
    });
  }

  function markCancelDispatched({
    sourceSessionId: rawSourceSessionId = undefined,
    sessionId: aliasSessionId = undefined,
    engineKey = null,
    runId,
    engineGeneration = undefined,
    wireId = undefined,
    cancelWireId = undefined,
  }) {
    return runInTx(() => {
      const sourceSessionId = resolveSessionKeyInDb(rawSourceSessionId ?? aliasSessionId, engineKey).sessionKey;
      const sess = stmtGetSession.get(sourceSessionId);
      const effGen = engineGeneration !== undefined
        ? String(engineGeneration || '')
        : String(sess?.cancel_target_engine_generation ?? sess?.active_engine_generation ?? '');
      const effWire = wireId !== undefined
        ? wireId
        : (sess?.cancel_target_wire_id ?? sess?.active_wire_id ?? cancelWireId ?? null);
      const res = stmtMarkCancelDispatchedCas.run(Date.now(), sourceSessionId, runId, effGen, effWire);
      return { ok: true, updated: Number(res.changes) === 1 };
    });
  }

  /**
   * Routes a legacy Host direct `session/cancel` notification through Executor ownership (`P0-1`, `P0-3`, `P0-6`):
   * - Validates optional `expectedOperationId` / `expectedRunId` so a late cancel for A NEVER kills newer B!
   * - If the active item is STILL `'reserved'` (pre-write / awaiting `session/load`), cancels it atomically
   *   inside SQLite without sending an orphan wire cancel!
   */
  function requestDirectCancel({ sourceSessionId: rawSessionId, engineKey = null, expectedOperationId = null, expectedRunId = null }) {
    return runInTx(() => {
      registerOrRenewLease();
      const { sessionKey: sourceSessionId } = resolveSessionKeyInDb(rawSessionId, engineKey);
      const sess = stmtGetSession.get(sourceSessionId);
      if (!sess || !sess.active_run_id || (sess.phase !== 'running' && sess.phase !== 'waiting_background')) {
        return { hasActiveRun: false, shouldSendCancel: false };
      }
      if (isOwnedByOtherLiveBrokerInTx(sess)) {
        return { hasActiveRun: true, shouldSendCancel: false, reason: 'owned_by_other_live_broker' };
      }
      if (expectedOperationId && sess.active_operation_id !== expectedOperationId) {
        return {
          hasActiveRun: true,
          targetMismatch: true,
          shouldSendCancel: false,
          activeOperationId: sess.active_operation_id ?? null,
          activeRunId: sess.active_run_id ?? null,
        };
      }
      if (expectedRunId && sess.active_run_id !== expectedRunId) {
        return {
          hasActiveRun: true,
          targetMismatch: true,
          shouldSendCancel: false,
          activeOperationId: sess.active_operation_id ?? null,
          activeRunId: sess.active_run_id ?? null,
        };
      }
      const now = Date.now();
      const activeItem = sess.active_item_id ? stmtGetQueueItem.get(sess.active_item_id) : null;
      if (activeItem && activeItem.state === 'reserved') {
        const cancelledRunId = sess.active_run_id ?? null;
        const cancelledOperationId = sess.active_operation_id ?? null;
        // Pre-write cancellation (never sent to engine stdin): revoke atomically inside SQLite TX!
        stmtMarkQueueStateCas.run('removed', 'USER_CANCELLED_PRE_WRITE', 'Cancelled before engine dispatch', now, activeItem.item_id, activeItem.version);
        stmtSetSessionTerminalCas.run('aborted', 'user_cancel_confirmed', 'confirmed', 1, 1, now, sourceSessionId, sess.writer_generation);
        return {
          hasActiveRun: true,
          cancelledPreWrite: true,
          shouldSendCancel: false,
          cancelledRunId,
          cancelledOperationId,
          session: formatSessionRow(stmtGetSession.get(sourceSessionId)),
        };
      }
      stmtSetCancelRequested.run(sess.active_run_id, now, sourceSessionId, sess.active_run_id);
      const updated = stmtGetSession.get(sourceSessionId);
      return {
        hasActiveRun: true,
        shouldSendCancel: true,
        target: {
          runId: updated.active_run_id,
          engineKey: updated.engine_key,
          engineGeneration: updated.cancel_target_engine_generation ?? updated.active_engine_generation,
          wireId: updated.cancel_target_wire_id ?? updated.active_wire_id,
          ownerBrokerId: updated.owner_broker_id,
        },
        session: formatSessionRow(updated),
      };
    });
  }

  /**
   * Idempotent, strictly version-guarded queue & run control operations.
   */
  function operate({
    operationId,
    sourceSessionId: rawSourceSessionId = undefined,
    sessionId: aliasSessionId = undefined,
    action: rawAction,
    itemId = null,
    expectedVersion = null,
    expectedRunId: rawExpectedRunId = null,
    expectedOperationId = null,
    expectedRevision = null,
    patch = null,
    payload = null,
    engineKey = null,
    accessMode = 'managed',
    orderedItemIds = null,
    choice = null,
    resendOperationId = null,
    resendItemId = null,
    steerResume = false,
    resolveOperationState = null,
    probeBackgroundForSession = null,
    receiptStore = null,
  }) {
    const rawSessionId = rawSourceSessionId ?? aliasSessionId;
    const resolvedSession = resolveSessionKeyInDb(rawSessionId, engineKey);
    const sourceSessionId = resolvedSession.sessionKey;
    const nativeSessionId = resolvedSession.nativeSessionId;
    const action = rawAction === 'cancel_active' ? 'cancel_run' : rawAction;
    const expectedRunId = rawAction === 'cancel_active' && !rawExpectedRunId && !expectedOperationId
      ? (stmtGetSession.get(sourceSessionId)?.active_run_id ?? 'none')
      : rawExpectedRunId;
    const effectiveEngineKey = engineKey || 'antigravity';
    // P0-4 / P0-5: Perform ONLY file/transcript/in-memory/DB probing OUTSIDE `runInTx`
    // (preserving in-memory `settled_unpersisted` positive proof AND source DB probe for `stopReasonMissing`),
    // refuse on ANY read error, then re-read P1 `operations` INSIDE `BEGIN IMMEDIATE` before creating `resend_copy`!
    let outerProbeEvidence = null;
    let outerBgProbe = null;
    if (action === 'resolve_unverified' && itemId) {
      const preItem = stmtGetQueueItem.get(itemId);
      if (preItem && preItem.source_session_id === sourceSessionId && preItem.state === 'unverified') {
        if (typeof resolveOperationState === 'function') {
          let preEv;
          try {
            preEv = resolveOperationState(preItem.operation_id);
          } catch (err) {
            throw makeError('EVIDENCE_READ_ERROR', `Failed to verify P1 receipt evidence before resolve_unverified: ${err?.message || 'read error'}`);
          }
          if (isEvidenceReadError(preEv)) {
            throw makeError('EVIDENCE_READ_ERROR', `Evidence probe reported read error (${preEv?.reason || 'read_error'}); refusing resolve_unverified.`);
          }
          if (isEvidenceIncomplete(preEv)) {
            throw makeError('EVIDENCE_INCOMPLETE', `Evidence probe reported incomplete trailing record (${preEv?.reason || 'incomplete'}); refusing resolve_unverified.`);
          }
          const preVerdict = preEv?.verdict ?? preEv?.state ?? null;
          const isPositiveReceipt = preVerdict === 'settled'
            || preVerdict === 'settled_oversized'
            || preVerdict === 'settled_unpersisted'
            || preVerdict === 'settled_oversized_unpersisted'
            || preVerdict === 'confirmed_received';
          // P0 #3: Write entry shares the EXACT SAME positive `isEvidenceVerifiedAbsent` predicate as display!
          // Non-positive verdicts that did not prove absence (e.g. `unknown_operation`, `in_flight`) MUST NOT create copies or skip.
          if (!isPositiveReceipt && !isEvidenceVerifiedAbsent(preEv)) {
            throw makeError('EVIDENCE_NOT_VERIFIED_ABSENT', `Evidence verdict (${String(preVerdict)}) does not prove absent receipt; refusing resolve_unverified.`);
          }
          outerProbeEvidence = preEv ?? null;
        }
        if (typeof probeBackgroundForSession === 'function') {
          try {
            outerBgProbe = probeBackgroundForSession(sourceSessionId, preItem.engine_key);
          } catch {
            outerBgProbe = { state: 'unreadable' };
          }
        }
      }
    }

    return runInTx(() => {
      if (action === 'resolve_unverified' && !ensureWriterTokenReady({ forceRetry: true })) {
        throw makeError('BROKER_IDENTITY_UNVERIFIED', 'Cannot resolve unverified item without a verified Windows process start token');
      }
      registerOrRenewLease();
      const idem = checkOrReplayIdempotent(operationId, sourceSessionId, action, {
        itemId,
        expectedVersion,
        expectedRunId,
        ...(expectedOperationId ? { expectedOperationId } : {}),
        expectedRevision,
        patch,
        orderedItemIds,
        choice,
        resendOperationId,
        resendItemId,
        ...(steerResume ? { steerResume: true } : {}),
        ...(payload ? { payload } : {}),
      });
      if (idem.replayed) {
        const curSess = stmtGetSession.get(sourceSessionId);
        // P0-6: If `cancel_run` / `steer_item` / `enqueue_and_steer` committed `cancel_state = 'requested'`
        // before a crash prevented `stdin.write(session/cancel)`, idempotent replay MUST allow re-dispatching the cancel!
        const replayTargetRunId = expectedRunId ?? idem.result?.cancelRequestedRunId ?? null;
        const cancelActionPending = (action === 'cancel_run' || action === 'steer_item' || action === 'enqueue_and_steer')
          && curSess
          && curSess.active_run_id
          && replayTargetRunId
          && curSess.active_run_id === replayTargetRunId
          && curSess.cancel_state === 'requested';
        if (cancelActionPending && isOwnedByOtherLiveBrokerInTx(curSess)) {
          throw makeError('SESSION_OWNED_BY_LIVE_BROKER', `Session ${sourceSessionId} active run is owned by another live broker (${curSess.owner_broker_id}); cannot deliver cancel on replay`);
        }
        const shouldReplayCancel = Boolean(cancelActionPending);
        // P1 #1: If `start_item` replay lacks a recorded `dispatchOutcome` (e.g. crash or SQLITE_BUSY right after
        // stdin.write before `recordOperateDispatchOutcome` committed), infer ground-truth dispatch outcome
        // authoritatively from SQLite queue/session/P1 state inside this SAME transaction!
        let replayResult = idem.result;
        if (action === 'start_item' && !replayResult?.dispatchOutcome) {
          const inferred = inferStartDispatchOutcomeInTx(curSess, replayResult);
          if (inferred) {
            replayResult = {
              ...replayResult,
              dispatchOutcome: inferred,
            };
          }
        }
        return {
          ...replayResult,
          replayed: true,
          reservedForDispatch: null,
          sendEngineCancel: Boolean(shouldReplayCancel),
          ...(shouldReplayCancel ? {
            cancelTarget: {
              runId: curSess.active_run_id,
              engineKey: curSess.engine_key,
              engineGeneration: curSess.cancel_target_engine_generation ?? curSess.active_engine_generation,
              wireId: curSess.cancel_target_wire_id ?? curSess.active_wire_id,
              ownerBrokerId: curSess.owner_broker_id,
            },
          } : {}),
          session: formatSessionRow(curSess),
        };
      }

      const sess = stmtGetSession.get(sourceSessionId);
      const now = Date.now();
      let reservedForDispatch = null;
      let sendEngineCancel = false;
      let cancelTarget = null;
      let outcome = {};

      if (action === 'edit') {
        if (!sess) throw makeError('SESSION_NOT_FOUND', `Session ${sourceSessionId} not found`);
        if (!Number.isInteger(expectedVersion)) throw makeError('EXPECTED_VERSION_REQUIRED', 'edit requires integer expectedVersion');
        const item = stmtGetQueueItem.get(itemId);
        if (!item || item.source_session_id !== sourceSessionId) throw makeError('ITEM_NOT_FOUND', `Queue item ${itemId} not found`);
        if (item.state !== 'queued') throw makeError('ITEM_NOT_EDITABLE', `Cannot edit queue item in state ${item.state}`);
        if (item.version !== expectedVersion) {
          throw makeError('VERSION_CONFLICT', `Expected version ${expectedVersion}, actual ${item.version}`);
        }
        const prevPayload = parseJsonSafe(item.payload_json, {});
        const newText = typeof patch?.text === 'string' ? patch.text : (prevPayload.normalizedText ?? '');
        const prevBlocks = Array.isArray(prevPayload.prompt) ? prevPayload.prompt : [];
        const preservedNonText = prevBlocks.filter(b => !(b && typeof b === 'object' && b.type === 'text') && typeof b !== 'string');
        // P1 #3: When caller provides validated `patch.prompt` generated from the exact same `mergedInput`
        // as `patch.structuredInput`, use it directly so displayed attachments & dispatched blocks NEVER diverge!
        const nextPrompt = Array.isArray(patch?.prompt) && patch.prompt.length > 0
          ? patch.prompt
          : [...(newText.length > 0 || preservedNonText.length === 0 ? [{ type: 'text', text: newText }] : []), ...preservedNonText];
        const nextPayloadInput = { ...prevPayload, text: newText, prompt: nextPrompt };
        if (Array.isArray(patch?.structuredInput)) {
          nextPayloadInput.structuredInput = patch.structuredInput;
        } else if (Array.isArray(prevPayload.structuredInput)) {
          // P1 #4: Replace the first non-attachment text block and DROP stale extra text blocks
          // so projected `structuredInput` and dispatched `prompt` NEVER diverge!
          const ATTACHED_RE = /^Attached file(?: "(?:\\.|[^"\\])+": "(?:\\.|[^"\\])+"|: "(?:\\.|[^"\\])+")$/;
          let replaced = false;
          const updatedStructured = [];
          for (const part of prevPayload.structuredInput) {
            if (part && typeof part === 'object' && part.type === 'text' && typeof part.text === 'string' && !ATTACHED_RE.test(part.text)) {
              if (!replaced) {
                replaced = true;
                updatedStructured.push({ ...part, text: newText });
              }
              continue;
            }
            updatedStructured.push(part);
          }
          if (!replaced && newText.length > 0) {
            updatedStructured.unshift({ type: 'text', text: newText, text_elements: [] });
          }
          nextPayloadInput.structuredInput = updatedStructured;
        }
        const nextPayload = normalizeAndValidatePayload(nextPayloadInput, attachmentSpoolDir);
        db.prepare('UPDATE executor_queue SET payload_json = ?, version = version + 1, updated_at = ? WHERE item_id = ?')
          .run(JSON.stringify(nextPayload), now, itemId);
        stmtBumpRevision.run(now, sourceSessionId);
        outcome = { item: formatQueueRow(stmtGetQueueItem.get(itemId)) };
      } else if (action === 'remove') {
        if (!sess) throw makeError('SESSION_NOT_FOUND', `Session ${sourceSessionId} not found`);
        if (!Number.isInteger(expectedVersion)) throw makeError('EXPECTED_VERSION_REQUIRED', 'remove requires integer expectedVersion');
        const item = stmtGetQueueItem.get(itemId);
        if (!item || item.source_session_id !== sourceSessionId) throw makeError('ITEM_NOT_FOUND', `Queue item ${itemId} not found`);
        if (item.state !== 'queued') {
          throw makeError('ITEM_NOT_REMOVABLE', `Cannot remove queue item in state ${item.state}`);
        }
        if (item.version !== expectedVersion) {
          throw makeError('VERSION_CONFLICT', `Expected version ${expectedVersion}, actual ${item.version}`);
        }
        stmtMarkQueueStateCas.run('removed', null, null, now, itemId, item.version);
        stmtBumpRevision.run(now, sourceSessionId);
        outcome = { item: formatQueueRow(stmtGetQueueItem.get(itemId)) };
      } else if (action === 'start_item') {
        // P0 #3: Normal "Start B" MUST strictly enforce idle inside `BEGIN IMMEDIATE` and NEVER cancel an active run A!
        if (!sess) throw makeError('SESSION_NOT_FOUND', `Session ${sourceSessionId} not found`);
        if (sess.access_mode !== 'managed') {
          throw makeError('CONTROL_UNSUPPORTED', `Session accessMode=${sess.access_mode} does not support start_item`);
        }
        if (!Number.isInteger(expectedVersion)) throw makeError('EXPECTED_VERSION_REQUIRED', 'start_item requires integer expectedVersion');
        if (sess.active_run_id || sess.phase === 'running' || sess.phase === 'waiting_background') {
          throw makeError('SESSION_BUSY', 'The source is no longer idle. Its queued messages were kept.');
        }
        if (isOwnedByOtherLiveBrokerInTx(sess)) {
          throw makeError('SESSION_OWNED_BY_LIVE_BROKER', `Session ${sourceSessionId} is currently owned by live broker ${sess.owner_broker_id}`);
        }
        if (sess.pause_reason === 'confirmed_received_still_running') {
          throw makeError('CONFIRMED_RECEIVED_STILL_RUNNING', 'Previous turn was confirmed received by engine without completion proof; verify completion or cancel before starting');
        }
        if (Number(stmtCountBlockingUnverified.get(sourceSessionId)?.cnt ?? 0) > 0) {
          throw makeError('UNVERIFIED_HEAD_BLOCKING', 'Resolve unverified queue head before starting another message');
        }
        const item = stmtGetQueueItem.get(itemId);
        if (!item || item.source_session_id !== sourceSessionId) throw makeError('ITEM_NOT_FOUND', `Queue item ${itemId} not found`);
        if (item.state !== 'queued' && !(options.allowReclaimUnconfirmed && (item.state === 'reserved' || item.state === 'dispatching') && !item.sent_confirmed)) {
          throw makeError('ITEM_NOT_QUEUED', `Cannot start item in state ${item.state}`);
        }
        if (item.state !== 'queued') {
          db.prepare("UPDATE executor_queue SET state = 'queued', seq = COALESCE(original_seq, seq), original_seq = NULL, updated_at = ? WHERE item_id = ?").run(now, itemId);
          stmtSetSessionIdleCas.run(0, null, now, sourceSessionId, sess.writer_generation);
        } else if (item.version !== expectedVersion) {
          throw makeError('VERSION_CONFLICT', `Expected version ${expectedVersion}, actual ${item.version}`);
        }
        const minRow = db.prepare("SELECT MIN(seq) AS minSeq FROM executor_queue WHERE source_session_id = ? AND state = 'queued'").get(sourceSessionId);
        const targetSeq = Number(minRow?.minSeq ?? 1) - 1;
        db.prepare('UPDATE executor_queue SET original_seq = COALESCE(original_seq, seq), seq = ?, version = version + 1, updated_at = ? WHERE item_id = ?').run(targetSeq, now, itemId);
        stmtSetAutoDrainPaused.run(0, 0, 0, now, sourceSessionId);
        reservedForDispatch = tryReserveHeadInTx(sourceSessionId, itemId);
        if (!reservedForDispatch) {
          throw makeError('START_NOT_CLAIMED', 'Queued item could not be claimed for immediate dispatch.');
        }
        outcome = {
          startedItemId: itemId,
          startedRunId: reservedForDispatch.runId,
          startedItemVersion: reservedForDispatch.itemVersion,
          autoDrainPaused: false,
          dispatchedItemId: reservedForDispatch?.item?.itemId ?? null,
        };
      } else if (action === 'enqueue_and_steer') {
        // P0 #2: Single-transaction composer direct-steer — validates engineKey, owner, and target run identity BEFORE inserting any queue row!
        if (sess && engineKey && sess.engine_key !== engineKey) {
          throw makeError('ENGINE_KEY_MISMATCH', `Session ${sourceSessionId} is bound to engine ${sess.engine_key}, not ${engineKey}`);
        }
        const effectiveSess = sess ?? ensureSessionInTx(sourceSessionId, effectiveEngineKey, accessMode);
        if (effectiveSess.access_mode !== 'managed') {
          throw makeError('CONTROL_UNSUPPORTED', `Session accessMode=${effectiveSess.access_mode} does not support enqueue_and_steer`);
        }
        if (effectiveSess.active_run_id && isOwnedByOtherLiveBrokerInTx(effectiveSess)) {
          throw makeError('SESSION_OWNED_BY_LIVE_BROKER', `Session ${sourceSessionId} is currently owned by live broker ${effectiveSess.owner_broker_id}`);
        }
        if (effectiveSess.pause_reason === 'confirmed_received_still_running') {
          throw makeError('CONFIRMED_RECEIVED_STILL_RUNNING', 'Previous turn was confirmed received by engine without completion proof; verify completion or cancel before steering');
        }
        if (Number(stmtCountBlockingUnverified.get(sourceSessionId)?.cnt ?? 0) > 0) {
          throw makeError('UNVERIFIED_HEAD_BLOCKING', 'Resolve unverified queue head before steering another message');
        }
        if (expectedRunId && effectiveSess.active_run_id !== expectedRunId) {
          throw makeError('RUN_ID_MISMATCH', `Expected activeRunId=${expectedRunId}, actual=${effectiveSess.active_run_id ?? 'none'}`);
        }
        if (expectedOperationId && effectiveSess.active_operation_id !== expectedOperationId) {
          throw makeError('CANCEL_TARGET_MISMATCH', `Expected activeOperationId=${expectedOperationId}, actual=${effectiveSess.active_operation_id ?? 'none'}`);
        }
        if (Number.isFinite(options.maxQueueDepth) && options.maxQueueDepth > 0) {
          const queuedCnt = Number(db.prepare("SELECT COUNT(*) AS cnt FROM executor_queue WHERE source_session_id = ? AND state = 'queued'").get(sourceSessionId)?.cnt ?? 0);
          if (queuedCnt >= options.maxQueueDepth) {
            throw makeError('QUEUE_FULL', `Too many prompts are already queued for session ${sourceSessionId}`);
          }
        }
        const normalizedPayload = normalizeAndValidatePayload(payload, attachmentSpoolDir);
        const effectiveItemId = typeof itemId === 'string' && itemId.trim() ? itemId.trim() : `queue:${operationId}`;
        const minRow = db.prepare("SELECT MIN(seq) AS minSeq FROM executor_queue WHERE source_session_id = ? AND state = 'queued'").get(sourceSessionId);
        const targetSeq = Number(minRow?.minSeq ?? 1) - 1;
        stmtInsertQueue.run(
          effectiveItemId,
          sourceSessionId,
          nativeSessionId,
          String(effectiveSess.engine_key),
          targetSeq,
          'queued',
          operationId,
          JSON.stringify(normalizedPayload),
          now,
          now,
        );
        stmtBumpRevision.run(now, sourceSessionId);

        if (effectiveSess.active_run_id && (effectiveSess.phase === 'running' || effectiveSess.phase === 'waiting_background')) {
          const targetRunId = effectiveSess.active_run_id;
          const activeItem = effectiveSess.active_item_id ? stmtGetQueueItem.get(effectiveSess.active_item_id) : null;
          if (activeItem && activeItem.state === 'reserved') {
            const cancelledOperationId = effectiveSess.active_operation_id ?? null;
            stmtMarkQueueStateCas.run('removed', 'USER_CANCELLED_PRE_WRITE', 'Cancelled before engine dispatch', now, activeItem.item_id, activeItem.version);
            stmtSetSessionTerminalCas.run('aborted', 'user_cancel_confirmed', 'confirmed', 0, 0, now, sourceSessionId, effectiveSess.writer_generation);
            reservedForDispatch = tryReserveHeadInTx(sourceSessionId, effectiveItemId);
            sendEngineCancel = false;
            outcome = {
              steeredItemId: effectiveItemId,
              cancelRequestedRunId: targetRunId,
              cancelledRunId: targetRunId,
              cancelledOperationId,
              cancelState: 'confirmed',
              cancelledPreWrite: true,
              autoDrainPaused: false,
              dispatchedItemId: reservedForDispatch?.item?.itemId ?? null,
            };
          } else {
            stmtSetCancelRequestedForSteer.run(targetRunId, effectiveItemId, now, sourceSessionId, targetRunId);
            const refreshed = stmtGetSession.get(sourceSessionId);
            sendEngineCancel = true;
            cancelTarget = {
              runId: refreshed.active_run_id,
              engineKey: refreshed.engine_key,
              engineGeneration: refreshed.cancel_target_engine_generation ?? refreshed.active_engine_generation,
              wireId: refreshed.cancel_target_wire_id ?? refreshed.active_wire_id,
              ownerBrokerId: refreshed.owner_broker_id,
            };
            outcome = {
              steeredItemId: effectiveItemId,
              cancelRequestedRunId: targetRunId,
              cancelState: 'requested',
              autoDrainPaused: true,
            };
          }
        } else {
          stmtSetAutoDrainPaused.run(0, 0, 0, now, sourceSessionId);
          reservedForDispatch = tryReserveHeadInTx(sourceSessionId, effectiveItemId);
          outcome = {
            steeredItemId: effectiveItemId,
            alreadyEnded: true,
            autoDrainPaused: false,
            dispatchedItemId: reservedForDispatch?.item?.itemId ?? null,
          };
        }
      } else if (action === 'steer_item') {
        if (!sess) throw makeError('SESSION_NOT_FOUND', `Session ${sourceSessionId} not found`);
        if (sess.access_mode !== 'managed') {
          throw makeError('CONTROL_UNSUPPORTED', `Session accessMode=${sess.access_mode} does not support steer_item`);
        }
        if (sess.active_run_id && isOwnedByOtherLiveBrokerInTx(sess)) {
          throw makeError('SESSION_OWNED_BY_LIVE_BROKER', `Session ${sourceSessionId} is currently owned by live broker ${sess.owner_broker_id}`);
        }
        if (!Number.isInteger(expectedVersion)) throw makeError('EXPECTED_VERSION_REQUIRED', 'steer_item requires integer expectedVersion');
        if (sess.pause_reason === 'confirmed_received_still_running') {
          throw makeError('CONFIRMED_RECEIVED_STILL_RUNNING', 'Previous turn was confirmed received by engine without completion proof; verify completion or cancel before steering');
        }
        if (Number(stmtCountBlockingUnverified.get(sourceSessionId)?.cnt ?? 0) > 0) {
          throw makeError('UNVERIFIED_HEAD_BLOCKING', 'Resolve unverified queue head before steering another message');
        }
        if (expectedRunId && sess.active_run_id !== expectedRunId) {
          throw makeError('RUN_ID_MISMATCH', `Expected activeRunId=${expectedRunId}, actual=${sess.active_run_id ?? 'none'}`);
        }
        if (expectedOperationId && sess.active_operation_id !== expectedOperationId) {
          throw makeError('CANCEL_TARGET_MISMATCH', `Expected activeOperationId=${expectedOperationId}, actual=${sess.active_operation_id ?? 'none'}`);
        }
        const item = stmtGetQueueItem.get(itemId);
        if (!item || item.source_session_id !== sourceSessionId) throw makeError('ITEM_NOT_FOUND', `Queue item ${itemId} not found`);
        if (item.state !== 'queued') throw makeError('ITEM_NOT_QUEUED', `Cannot steer item in state ${item.state}`);
        if (item.version !== expectedVersion) {
          throw makeError('VERSION_CONFLICT', `Expected version ${expectedVersion}, actual ${item.version}`);
        }
        // Atomically promote target item to head of queue inside the SAME transaction!
        const minRow = db.prepare("SELECT MIN(seq) AS minSeq FROM executor_queue WHERE source_session_id = ? AND state = 'queued'").get(sourceSessionId);
        const targetSeq = Number(minRow?.minSeq ?? 1) - 1;
        db.prepare('UPDATE executor_queue SET seq = ?, version = version + 1, updated_at = ? WHERE item_id = ?').run(targetSeq, now, itemId);
        stmtBumpRevision.run(now, sourceSessionId);

        if (sess.active_run_id && (sess.phase === 'running' || sess.phase === 'waiting_background')) {
          const targetRunId = sess.active_run_id;
          const activeItem = sess.active_item_id ? stmtGetQueueItem.get(sess.active_item_id) : null;
          if (activeItem && activeItem.state === 'reserved') {
            const cancelledOperationId = sess.active_operation_id ?? null;
            stmtMarkQueueStateCas.run('removed', 'USER_CANCELLED_PRE_WRITE', 'Cancelled before engine dispatch', now, activeItem.item_id, activeItem.version);
            stmtSetSessionTerminalCas.run('aborted', 'user_cancel_confirmed', 'confirmed', 0, 0, now, sourceSessionId, sess.writer_generation);
            reservedForDispatch = tryReserveHeadInTx(sourceSessionId, itemId);
            sendEngineCancel = false;
            outcome = {
              steeredItemId: itemId,
              cancelRequestedRunId: targetRunId,
              cancelledRunId: targetRunId,
              cancelledOperationId,
              cancelState: 'confirmed',
              cancelledPreWrite: true,
              autoDrainPaused: false,
              dispatchedItemId: reservedForDispatch?.item?.itemId ?? null,
            };
          } else {
            stmtSetCancelRequestedForSteer.run(targetRunId, itemId, now, sourceSessionId, targetRunId);
            const refreshed = stmtGetSession.get(sourceSessionId);
            sendEngineCancel = true;
            cancelTarget = {
              runId: refreshed.active_run_id,
              engineKey: refreshed.engine_key,
              engineGeneration: refreshed.cancel_target_engine_generation ?? refreshed.active_engine_generation,
              wireId: refreshed.cancel_target_wire_id ?? refreshed.active_wire_id,
              ownerBrokerId: refreshed.owner_broker_id,
            };
            outcome = {
              steeredItemId: itemId,
              cancelRequestedRunId: targetRunId,
              cancelState: 'requested',
              autoDrainPaused: true,
            };
          }
        } else {
          stmtSetAutoDrainPaused.run(0, 0, 0, now, sourceSessionId);
          reservedForDispatch = tryReserveHeadInTx(sourceSessionId, itemId);
          outcome = {
            steeredItemId: itemId,
            alreadyEnded: true,
            autoDrainPaused: false,
            dispatchedItemId: reservedForDispatch?.item?.itemId ?? null,
          };
        }
      } else if (action === 'priority_next') {
        if (!sess) throw makeError('SESSION_NOT_FOUND', `Session ${sourceSessionId} not found`);
        if (!Number.isInteger(expectedVersion)) throw makeError('EXPECTED_VERSION_REQUIRED', 'priority_next requires integer expectedVersion');
        const item = stmtGetQueueItem.get(itemId);
        if (!item || item.source_session_id !== sourceSessionId) throw makeError('ITEM_NOT_FOUND', `Queue item ${itemId} not found`);
        if (item.state !== 'queued') throw makeError('ITEM_NOT_QUEUED', `Cannot prioritize item in state ${item.state}`);
        if (item.version !== expectedVersion) {
          throw makeError('VERSION_CONFLICT', `Expected version ${expectedVersion}, actual ${item.version}`);
        }
        const minRow = db.prepare("SELECT MIN(seq) AS minSeq FROM executor_queue WHERE source_session_id = ? AND state = 'queued'").get(sourceSessionId);
        const targetSeq = Number(minRow?.minSeq ?? 1) - 1;
        db.prepare('UPDATE executor_queue SET seq = ?, version = version + 1, updated_at = ? WHERE item_id = ?').run(targetSeq, now, itemId);
        stmtBumpRevision.run(now, sourceSessionId);
        outcome = { item: formatQueueRow(stmtGetQueueItem.get(itemId)) };
      } else if (action === 'reorder') {
        if (!sess) throw makeError('SESSION_NOT_FOUND', `Session ${sourceSessionId} not found`);
        if (!Number.isInteger(expectedRevision)) throw makeError('EXPECTED_REVISION_REQUIRED', 'reorder requires integer expectedRevision');
        if (sess.revision !== expectedRevision) {
          throw makeError('VERSION_CONFLICT', `Expected session revision ${expectedRevision}, actual ${sess.revision}`);
        }
        if (!Array.isArray(orderedItemIds) || orderedItemIds.length === 0) {
          throw makeError('INVALID_REORDER', 'orderedItemIds must be a non-empty array');
        }
        const queuedRows = db.prepare("SELECT item_id FROM executor_queue WHERE source_session_id = ? AND state = 'queued' ORDER BY seq ASC").all(sourceSessionId);
        const queuedIds = new Set(queuedRows.map(r => r.item_id));
        const uniqueOrdered = new Set(orderedItemIds);
        if (orderedItemIds.length !== queuedIds.size || uniqueOrdered.size !== queuedIds.size || orderedItemIds.some(id => !queuedIds.has(id))) {
          throw makeError('INVALID_REORDER', 'orderedItemIds must exactly match current queued item IDs without duplicates');
        }
        const baseSeq = Number(stmtMaxSeq.get(sourceSessionId)?.maxSeq ?? 0) + 1;
        const stmtSetSeq = db.prepare('UPDATE executor_queue SET seq = ?, version = version + 1, updated_at = ? WHERE item_id = ?');
        for (let i = 0; i < orderedItemIds.length; i++) {
          stmtSetSeq.run(baseSeq + i, now, orderedItemIds[i]);
        }
        stmtBumpRevision.run(now, sourceSessionId);
        outcome = { orderedItemIds };
      } else if (action === 'pause') {
        if (!sess) throw makeError('SESSION_NOT_FOUND', `Session ${sourceSessionId} not found`);
        if (expectedRevision !== null && sess.revision !== expectedRevision) {
          throw makeError('VERSION_CONFLICT', `Expected session revision ${expectedRevision}, actual ${sess.revision}`);
        }
        stmtSetAutoDrainPaused.run(1, 1, 1, now, sourceSessionId);
        outcome = { autoDrainPaused: true };
      } else if (action === 'resume') {
        if (!sess) throw makeError('SESSION_NOT_FOUND', `Session ${sourceSessionId} not found`);
        if (expectedRevision !== null && sess.revision !== expectedRevision) {
          throw makeError('VERSION_CONFLICT', `Expected session revision ${expectedRevision}, actual ${sess.revision}`);
        }
        if (sess.pause_reason === 'confirmed_received_still_running') {
          throw makeError('CONFIRMED_RECEIVED_STILL_RUNNING', 'Previous turn was confirmed received by engine without completion proof; verify completion or cancel before resuming auto-drain');
        }
        if (Number(stmtCountBlockingUnverified.get(sourceSessionId)?.cnt ?? 0) > 0) {
          throw makeError('UNVERIFIED_HEAD_BLOCKING', 'Resolve unverified queue head before resuming auto-drain');
        }
        stmtSetAutoDrainPaused.run(0, 0, 0, now, sourceSessionId);
        reservedForDispatch = tryReserveHeadInTx(sourceSessionId);
        outcome = { autoDrainPaused: false, dispatchedItemId: reservedForDispatch?.item?.itemId ?? null };
      } else if (action === 'cancel_run') {
        if (!expectedRunId && !expectedOperationId) {
          throw makeError('EXPECTED_RUN_ID_REQUIRED', 'cancel_run requires expectedRunId or expectedOperationId');
        }
        if (!sess) {
          outcome = { alreadyEnded: true, activeRunId: null };
        } else if (sess.access_mode !== 'managed') {
          throw makeError('CONTROL_UNSUPPORTED', `Session accessMode=${sess.access_mode} does not support cancel_run`);
        } else if (!sess.active_run_id) {
          outcome = { alreadyEnded: true, activeRunId: null };
        } else if (expectedRunId && sess.active_run_id !== expectedRunId) {
          throw makeError('RUN_ID_MISMATCH', `Expected activeRunId=${expectedRunId}, actual=${sess.active_run_id}`);
        } else if (expectedOperationId && sess.active_operation_id !== expectedOperationId) {
          throw makeError('CANCEL_TARGET_MISMATCH', `Expected activeOperationId=${expectedOperationId}, actual=${sess.active_operation_id}`);
        } else if (isOwnedByOtherLiveBrokerInTx(sess)) {
          throw makeError('SESSION_OWNED_BY_LIVE_BROKER', `Session ${sourceSessionId} is currently owned by live broker ${sess.owner_broker_id}`);
        } else {
          const targetRunId = sess.active_run_id;
          const activeItem = sess.active_item_id ? stmtGetQueueItem.get(sess.active_item_id) : null;
          if (activeItem && activeItem.state === 'reserved') {
            const cancelledOperationId = sess.active_operation_id ?? null;
            const pauseAfterPreWrite = steerResume ? 0 : 1;
            stmtMarkQueueStateCas.run('removed', 'USER_CANCELLED_PRE_WRITE', 'Cancelled before engine dispatch', now, activeItem.item_id, activeItem.version);
            stmtSetSessionTerminalCas.run('aborted', 'user_cancel_confirmed', 'confirmed', pauseAfterPreWrite, pauseAfterPreWrite, now, sourceSessionId, sess.writer_generation);
            if (steerResume) {
              reservedForDispatch = tryReserveHeadInTx(sourceSessionId);
            }
            sendEngineCancel = false;
            outcome = {
              cancelRequestedRunId: targetRunId,
              cancelledRunId: targetRunId,
              cancelledOperationId,
              cancelState: 'confirmed',
              cancelledPreWrite: true,
              autoDrainPaused: !steerResume,
            };
          } else {
            if (steerResume) {
              stmtSetCancelRequestedForSteer.run(targetRunId, itemId ?? null, now, sourceSessionId, targetRunId);
            } else {
              stmtSetCancelRequested.run(targetRunId, now, sourceSessionId, targetRunId);
            }
            const refreshed = stmtGetSession.get(sourceSessionId);
            sendEngineCancel = true;
            cancelTarget = {
              runId: refreshed.active_run_id,
              engineKey: refreshed.engine_key,
              engineGeneration: refreshed.cancel_target_engine_generation ?? refreshed.active_engine_generation,
              wireId: refreshed.cancel_target_wire_id ?? refreshed.active_wire_id,
              ownerBrokerId: refreshed.owner_broker_id,
            };
            outcome = { cancelRequestedRunId: targetRunId, cancelState: 'requested', autoDrainPaused: !steerResume };
          }
        }
      } else if (action === 'resolve_unverified') {
        if (!sess) throw makeError('SESSION_NOT_FOUND', `Session ${sourceSessionId} not found`);
        // Symmetric live-owner fence matching `reconcileUnverifiedItem` (`P1-1` / `P0-5`):
        // NEVER let a second live Broker overwrite another live Broker's session ownership on `resolve_unverified`!
        if (isOwnedByOtherLiveBrokerInTx(sess)) {
          throw makeError('SESSION_OWNED_BY_LIVE_BROKER', `Session ${sourceSessionId} is currently owned by live broker ${sess.owner_broker_id}`);
        }
        if (!Number.isInteger(expectedVersion)) throw makeError('EXPECTED_VERSION_REQUIRED', 'resolve_unverified requires integer expectedVersion');
        const item = stmtGetQueueItem.get(itemId);
        if (!item || item.source_session_id !== sourceSessionId || item.state !== 'unverified') {
          throw makeError('ITEM_NOT_UNVERIFIED', `Queue item ${itemId} is not in unverified state`);
        }
        if (item.version !== expectedVersion) {
          throw makeError('VERSION_CONFLICT', `Expected version ${expectedVersion}, actual ${item.version}`);
        }
        if (choice !== 'skip_and_continue' && choice !== 'resend_copy') {
          throw makeError('INVALID_CHOICE', 'choice must be skip_and_continue or resend_copy');
        }
        // P0-4: Check BOTH in-transaction SQLite P1 state AND outer in-memory Broker positive proof (`settled_unpersisted`)!
        // If EITHER side proves the engine already received/settled the original prompt, NEVER create a `resend_copy`!
        let p1TablesPresent = Boolean(receiptStore);
        const liveP1Op = receiptStore
          ? receiptStore.getOperation(item.operation_id)
          : (() => {
            try {
              const hasOpsTable = Boolean(db.prepare("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'operations' LIMIT 1").get());
              if (!hasOpsTable) return null;
              p1TablesPresent = true;
              const row = db.prepare('SELECT state, stop_reason, stop_reason_missing, result_json, evidence_json FROM operations WHERE operation_id = ? LIMIT 1').get(item.operation_id);
              return row ? { state: row.state, stopReason: row.stop_reason, stopReasonMissing: Boolean(row.stop_reason_missing), result: parseJsonSafe(row.result_json, null), evidence: parseJsonSafe(row.evidence_json, null) } : null;
            } catch (err) {
              throw makeError('EVIDENCE_READ_ERROR', `Failed to read P1 operation inside resolve_unverified transaction: ${err?.message || 'read error'}`);
            }
          })();
        const liveP1State = liveP1Op?.state ?? null;
        const outerVerdict = outerProbeEvidence?.verdict ?? outerProbeEvidence?.state ?? null;
        const positiveStates = new Set([
          'settled',
          'settled_oversized',
          'settled_unpersisted',
          'settled_oversized_unpersisted',
          'confirmed_received',
        ]);
        const effectivePositiveVerdict = positiveStates.has(liveP1State)
          ? liveP1State
          : (positiveStates.has(outerVerdict) ? outerVerdict : null);
        if (!effectivePositiveVerdict) {
          // P0 #1 & P1 #1 (Round 12/13): Re-check FULL persisted SQLite evidence integrity & completeness
          // INSIDE the final write TX using the EXACT SAME `isEvidenceReadError` & `isEvidenceIncomplete`
          // predicates as snapshot display (`isEvidenceVerifiedAbsent`), so display and write NEVER diverge!
          const liveEv = liveP1Op?.evidence && typeof liveP1Op.evidence === 'object' ? liveP1Op.evidence : null;
          const outerEv = outerProbeEvidence?.operation?.evidence && typeof outerProbeEvidence.operation.evidence === 'object'
            ? outerProbeEvidence.operation.evidence
            : null;
          if (liveEv) {
            if (liveEv.probeKind === 'matched') {
              throw makeError('EVIDENCE_INCOMPLETE', '源机证据已匹配但认领尚未落库，请等待核验完成后再决定。');
            }
            if (isEvidenceReadError(liveEv) || liveEv.continuityBroken === true || liveEv.rotated === true) {
              throw makeError('EVIDENCE_READ_ERROR', '源机证据连续性已受损或读取失败，无法确认原消息是否已投递，禁止重发或跳过。');
            }
            if (isEvidenceIncomplete(liveEv)) {
              throw makeError('EVIDENCE_INCOMPLETE', '源机证据尚未写完（含半行），请等待核验完成后再决定。');
            }
          }
          // P0 #1 & #2 (Round 39): Whenever P1 receipt tables exist (`p1TablesPresent`), REQUIRE valid
          // `claimedEventIdsDigest` + `unresolvedCount` credentials AND NEVER swallow SQLite read errors!
          // - Missing credentials on `liveEv` or `outerEv` -> fail closed (`EVIDENCE_INCOMPLETE`)!
          // - SQLite read error on `claimed_evidence` / `operations` -> fail closed (`EVIDENCE_READ_ERROR`)!
          if (p1TablesPresent) {
            const hasLiveCreds = Boolean(liveEv && typeof liveEv.claimedEventIdsDigest === 'string' && Number.isInteger(liveEv.unresolvedCount));
            const hasOuterCreds = Boolean(outerEv && typeof outerEv.claimedEventIdsDigest === 'string' && Number.isInteger(outerEv.unresolvedCount));
            if (!hasLiveCreds || (outerEv && !hasOuterCreds)) {
              throw makeError('EVIDENCE_INCOMPLETE', '源机证据缺少归属摘要凭据，请等待重新核验完成后再决定。');
            }
            let txClaimedDigest;
            let txUnresolvedCount;
            try {
              if (receiptStore) {
                txClaimedDigest = [...receiptStore.getClaimedEventIds(sourceSessionId)].sort().join('\0');
                txUnresolvedCount = receiptStore.getUnresolvedCount(sourceSessionId);
              } else {
                const claimedRows = db.prepare('SELECT native_event_id FROM claimed_evidence WHERE source_session_id = ?').all(sourceSessionId);
                txClaimedDigest = claimedRows.map(r => r.native_event_id).sort().join('\0');
                const unresRow = db.prepare(`
                  SELECT COUNT(*) AS cnt
                  FROM operations o
                  LEFT JOIN claimed_evidence c ON c.operation_id = o.operation_id
                  WHERE o.source_session_id = ?
                    AND o.state IN ('writing', 'in_flight', 'engine_exited_unverified', 'legacy_unverified')
                    AND c.operation_id IS NULL
                `).get(sourceSessionId);
                txUnresolvedCount = Number(unresRow?.cnt ?? 0);
              }
            } catch (err) {
              throw makeError('EVIDENCE_READ_ERROR', `Failed to verify claimed_evidence inside resolve_unverified transaction: ${err?.message || 'read error'}`);
            }
            const credList = outerEv ? [liveEv, outerEv] : [liveEv];
            for (const evObj of credList) {
              if (evObj.claimedEventIdsDigest !== txClaimedDigest || evObj.unresolvedCount !== txUnresolvedCount) {
                throw makeError('EVIDENCE_INCOMPLETE', '源机证据归属状态在核验后已变化，请等待重新核验完成后再决定。');
              }
            }
          }
        }
        if (effectivePositiveVerdict) {
          const receiptPersisted = positiveStates.has(liveP1State)
            && !String(effectivePositiveVerdict).includes('unpersisted');
          let waitingBackground = false;
          if (effectivePositiveVerdict === 'confirmed_received') {
            const crOpGen = liveP1Op?.engineGeneration ?? outerProbeEvidence?.operation?.engineGeneration ?? null;
            const crExitRow = resolveConfirmedReceivedExitRow({
              engineGeneration: crOpGen,
              engineKey: sess.engine_key,
              accessMode: sess.access_mode,
              receiptStore,
            });
            if (crExitRow) {
              stmtMarkQueueConsumed.run(now, itemId);
              stmtUpdateSessionLateReceiptOutcome.run('terminal', 'interrupted', 'broker_engine_exit', 1, 'interrupted', now, sourceSessionId);
            } else {
              stmtMarkQueueStateCas.run(
                'confirmed_received',
                'CONFIRMED_RECEIVED_STILL_RUNNING',
                '引擎已收到该请求但尚未返回结束结果，持续跟踪直至结算',
                now,
                itemId,
                item.version,
              );
              stmtUpdateSessionLateReceiptOutcome.run('idle', null, null, 1, 'confirmed_received_still_running', now, sourceSessionId);
            }
          } else {
            const srcEv = positiveStates.has(liveP1State) ? liveP1Op : outerProbeEvidence;
            const lateStop = srcEv?.stopReason ?? srcEv?.result?.stopReason ?? srcEv?.operation?.stopReason ?? null;
            const lateStopMissing = Boolean(srcEv?.stopReasonMissing ?? srcEv?.operation?.stopReasonMissing);
            const lateErr = srcEv?.error ?? srcEv?.result?.error ?? srcEv?.operation?.result?.error ?? null;
            const isOversized = effectivePositiveVerdict === 'settled_oversized' || effectivePositiveVerdict === 'settled_oversized_unpersisted';
            const bgTasks = probedTasks(sess, outerBgProbe);
            const bgEval = evaluateBackgroundWait({
              stopReasonMissing: lateStopMissing,
              bgTasks,
              detachedBgWithoutNotice: Boolean(sess.detached_bg_without_notice),
              dbProbeState: outerBgProbe?.state ?? null,
              prevDbNotFullyIdle: Boolean(sess.db_not_fully_idle),
              prevDbProbeState: sess.db_probe_state ?? null,
            });
            const decision = resolveTerminalDecision({
              evState: effectivePositiveVerdict,
              stopReason: lateStop,
              stopReasonMissing: lateStopMissing,
              error: lateErr,
              oversized: isOversized,
              bgTasks,
              detachedBgWithoutNotice: Boolean(sess.detached_bg_without_notice),
              dbNotFullyIdle: bgEval.dbNotFullyIdle,
              dbProbeState: bgEval.effectiveDbProbeState,
              cancelRequested: false,
              engineExited: false,
              autoDrainPaused: false,
            });
            stmtMarkQueueConsumed.run(now, itemId);
            if (decision.action === 'waiting_background') {
              waitingBackground = true;
              stmtSetSessionLateWaitingBg.run(
                brokerId,
                `run:late:${randomUUID()}`,
                item.operation_id,
                sess.detached_bg_without_notice ? 1 : 0,
                bgEval.dbNotFullyIdle ? 1 : 0,
                bgEval.effectiveDbProbeState,
                now,
                sourceSessionId,
              );
            } else {
              const latePause = (decision.pauseQueue || Boolean(sess.user_paused)) ? 1 : 0;
              const latePauseReason = decision.pauseQueue
                ? decision.terminalKind
                : (sess.user_paused ? 'user_paused' : null);
              stmtUpdateSessionLateReceiptOutcome.run(
                'terminal',
                decision.terminalKind,
                decision.terminalSource,
                latePause,
                latePauseReason,
                now,
                sourceSessionId,
              );
              // P0-1: When late receipt proves A completed cleanly and user did not pause, immediately reserve head B!
              if (decision.canAutoDrain && !sess.user_paused) {
                reservedForDispatch = tryReserveHeadInTx(sourceSessionId);
              }
            }
          }
          outcome = {
            autoUnlockedByReceipt: true,
            receiptPersisted,
            waitingBackground,
            verdict: effectivePositiveVerdict,
            resolvedItemId: itemId,
            choice,
            copyItem: null,
            dispatchedItemId: reservedForDispatch?.item?.itemId ?? null,
          };
        } else {
          stmtMarkQueueStateCas.run('removed', null, null, now, itemId, item.version);
          let copyItem = null;
          if (choice === 'resend_copy') {
            const newItemId = resendItemId || `q:${randomUUID()}`;
            const newOpId = resendOperationId || `op:resend:${randomUUID()}`;
            const minRow = db.prepare("SELECT MIN(seq) AS minSeq FROM executor_queue WHERE source_session_id = ? AND state = 'queued'").get(sourceSessionId);
            const frontSeq = Number(minRow?.minSeq ?? 1) - 1;
            stmtInsertQueue.run(
              newItemId,
              sourceSessionId,
              item.native_session_id ?? nativeSessionId,
              item.engine_key,
              frontSeq,
              'queued',
              newOpId,
              item.payload_json,
              now,
              now,
            );
            copyItem = formatQueueRow(stmtGetQueueItem.get(newItemId));
          }
          stmtSetAutoDrainPaused.run(0, 0, 0, now, sourceSessionId);
          reservedForDispatch = tryReserveHeadInTx(sourceSessionId);
          outcome = { resolvedItemId: itemId, choice, copyItem, dispatchedItemId: reservedForDispatch?.item?.itemId ?? null };
        }
      } else {
        throw makeError('UNKNOWN_ACTION', `Unsupported executor action: ${action}`);
      }

      const updatedSession = sess ? formatSessionRow(stmtGetSession.get(sourceSessionId)) : null;
      const baseRes = { ok: true, action, revision: updatedSession?.revision ?? 0, ...outcome };
      recordOpLog(operationId, sourceSessionId, action, idem.digest, baseRes);
      return {
        ...baseRes,
        replayed: false,
        reservedForDispatch,
        sendEngineCancel,
        cancelTarget,
        session: updatedSession,
      };
    });
  }

  /**
   * Single read-transaction snapshot (`BEGIN DEFERRED`) guaranteeing session & queue consistency (`P1-3`),
   * and honest terminal projection (`P1-4`).
   */
  function getSnapshot(rawSessionId, {
    engineKey = null,
    lookupRunId = null,
    linkState = 'connected',
    engineLabel = 'Antigravity Desktop',
    waitingPermission = false,
    unreadableUnverifiedItemIds = null,
    verifiedAbsentUnverified = null,
    includeUnconfirmedInFlightAsQueued = false,
  } = {}) {
    return runInReadTx(() => {
      const { sessionKey: sourceSessionId, nativeSessionId } = resolveSessionKeyInDb(rawSessionId, engineKey);
      const sessRow = stmtGetSession.get(sourceSessionId);
      const session = formatSessionRow(sessRow);
      const operationBindings = listNativeUserBindingsInTx(sourceSessionId);
      const runOutcome = typeof lookupRunId === 'string' && lookupRunId.trim()
        ? getRunOutcome(lookupRunId.trim())
        : null;
      const unreadableSet = unreadableUnverifiedItemIds instanceof Set ? unreadableUnverifiedItemIds : null;
      const verifiedAbsentMap = verifiedAbsentUnverified instanceof Map ? verifiedAbsentUnverified : null;
      const rawVisibleRows = includeUnconfirmedInFlightAsQueued
        ? db.prepare(`
            SELECT *, COALESCE(original_seq, seq) AS effective_seq
            FROM executor_queue
            WHERE source_session_id = ?
              AND (
                state IN ('queued', 'unverified', 'confirmed_received', 'failed')
                OR (state IN ('reserved', 'dispatching') AND sent_confirmed = 0)
              )
            ORDER BY CASE WHEN state IN ('reserved', 'dispatching') AND sent_confirmed = 0 THEN COALESCE(original_seq, seq) ELSE seq END ASC
          `).all(sourceSessionId).map(r => (
            (r.state === 'reserved' || r.state === 'dispatching') && !r.sent_confirmed
              ? { ...r, state: 'queued', seq: r.original_seq ?? r.seq }
              : r
          ))
        : stmtListVisibleQueue.all(sourceSessionId);
      const queue = rawVisibleRows.map(row => {
        const rawFormatted = formatQueueRow(row);
        const formatted = rawFormatted
          ? { ...rawFormatted, payload: compactPayloadForSnapshot(rawFormatted.payload, attachmentSpoolDir) }
          : null;
        if (formatted && formatted.state === 'unverified') {
          // P1 #2: Positive allowlist `(itemId, version)` — ONLY items actively probed & proven absent
          // in THIS snapshot (with matching version!) may surface the 2-choice resend/skip card!
          const isUnreadable = Boolean(unreadableSet?.has(formatted.itemId));
          const isVerifiedAbsent = Boolean(
            !isUnreadable
            && verifiedAbsentMap !== null
            && verifiedAbsentMap.get(formatted.itemId) === formatted.version,
          );
          return {
            ...formatted,
            evidenceUnreadable: isUnreadable,
            evidencePendingVerification: !isUnreadable && !isVerifiedAbsent,
            canChooseResendOrSkip: isVerifiedAbsent,
          };
        }
        return formatted;
      });
      if (!session) {
        return {
          exists: false,
          sourceSessionId,
          nativeSessionId,
          revision: 0,
          session: null,
          queue: [],
          operationBindings,
          ...(lookupRunId ? { runOutcome } : {}),
          honestStatus: deriveHonestSessionStatus({ accessMode: 'managed', linkState, waitingPermission }),
          availableActions: { enqueue: true, cancelRun: false, steer: false, resumeQueue: false, resolveUnverified: false },
        };
      }

      const hasAnyUnverified = queue.some(q => q.state === 'unverified');
      const hasUnreadableUnverified = queue.some(q => q.state === 'unverified' && q.evidenceUnreadable === true);
      const hasPendingVerificationUnverified = queue.some(q => q.state === 'unverified' && q.evidencePendingVerification === true);
      const hasActionableUnverified = queue.some(q => q.state === 'unverified' && q.canChooseResendOrSkip === true);
      const hasConfirmedReceived = queue.some(q => q.state === 'confirmed_received');

      let honestStatus = deriveHonestSessionStatus({
        accessMode: session.accessMode,
        engineLabel,
        linkState,
        phase: session.phase,
        terminalKind: session.terminalKind,
        waitingPermission,
        rpcInFlight: session.phase === 'running',
        trackedBackgroundTasks: session.backgroundTasks,
        detachedBackgroundWithoutNotice: session.detachedBgWithoutNotice,
        dbNotFullyIdle: session.dbNotFullyIdle,
        dbProbeState: session.dbProbeState,
        foregroundSettled: session.foregroundSettled,
      });
      const blockedByConfirmedReceived = session.pauseReason === 'confirmed_received_still_running' || hasConfirmedReceived;
      if (hasUnreadableUnverified && session.phase !== 'running' && session.phase !== 'waiting_background') {
        honestStatus = '源机证据暂不可读，无法核实投递结果，队列已暂停保护';
      } else if (hasPendingVerificationUnverified && !hasActionableUnverified && session.phase !== 'running' && session.phase !== 'waiting_background') {
        honestStatus = '正在核实源机回执，队列已暂停保护';
      } else if (blockedByConfirmedReceived && session.phase !== 'running' && session.phase !== 'waiting_background') {
        honestStatus = '上一轮已送达引擎但尚未返回结束结果，正在跟踪结算，队列已暂停保护';
      }

      const availableActions = {
        enqueue: true,
        cancelRun: session.accessMode === 'managed' && (session.phase === 'running' || session.phase === 'waiting_background') && Boolean(session.activeRunId),
        steer: session.accessMode === 'managed' && !hasAnyUnverified && !blockedByConfirmedReceived && queue.some(q => q.state === 'queued'),
        priorityNext: session.accessMode === 'managed' && !hasAnyUnverified && !blockedByConfirmedReceived && queue.some(q => q.state === 'queued'),
        resumeQueue: session.accessMode === 'managed' && session.autoDrainPaused && !hasAnyUnverified && !blockedByConfirmedReceived && queue.some(q => q.state === 'queued'),
        resolveUnverified: hasActionableUnverified,
      };

      return {
        exists: true,
        sourceSessionId,
        nativeSessionId: session.nativeSessionId ?? nativeSessionId,
        revision: session.revision,
        session,
        queue,
        operationBindings,
        ...(lookupRunId ? { runOutcome } : {}),
        honestStatus,
        evidenceUnreadable: hasUnreadableUnverified,
        evidencePendingVerification: hasPendingVerificationUnverified,
        availableActions,
      };
    });
  }

  function listWaitingBackgroundSessions(engineKey) {
    return db.prepare(`
      SELECT source_session_id FROM executor_sessions
      WHERE engine_key = ?
        AND phase = 'waiting_background'
    `).all(String(engineKey || '')).map(r => r.source_session_id);
  }

  function listRunningSessionDetails(engineKey) {
    const now = Date.now();
    return db.prepare(`
      SELECT source_session_id, active_operation_id, active_run_id, active_engine_generation, revision, owner_broker_id
      FROM executor_sessions
      WHERE engine_key = ?
        AND phase = 'running'
    `).all(String(engineKey || '')).map(r => {
      const ownerAlive = r.owner_broker_id === brokerId || isOwnedByOtherLiveBrokerInTx(r, now);
      return {
        sourceSessionId: r.source_session_id,
        operationId: r.active_operation_id ?? null,
        runId: r.active_run_id ?? null,
        engineGeneration: r.active_engine_generation ?? null,
        revision: r.revision ?? null,
        ownerBrokerId: r.owner_broker_id ?? null,
        ownerAlive,
      };
    });
  }

  function listWaitingBackgroundSessionDetails(engineKey) {
    return db.prepare(`
      SELECT source_session_id, active_operation_id, active_run_id, active_engine_generation, revision, owner_broker_id
      FROM executor_sessions
      WHERE engine_key = ?
        AND phase = 'waiting_background'
    `).all(String(engineKey || '')).map(r => ({
      sourceSessionId: r.source_session_id,
      operationId: r.active_operation_id ?? null,
      runId: r.active_run_id ?? null,
      engineGeneration: r.active_engine_generation ?? null,
      revision: r.revision ?? null,
      ownerBrokerId: r.owner_broker_id ?? null,
    }));
  }

  function hasUnreconciledSessionsForGeneration(engineGeneration) {
    if (!engineGeneration) return false;
    return stmtListActiveByGeneration.all(String(engineGeneration)).length > 0;
  }

  function listRecentExitRunOutcomes(engineKey, sinceMs = Date.now() - 24 * 60 * 60 * 1000) {
    const cutoff = Number.isFinite(sinceMs) ? Math.trunc(sinceMs) : (Date.now() - 24 * 60 * 60 * 1000);
    return db.prepare(`
      SELECT o.run_id, o.source_session_id, o.operation_id, o.terminal_kind, o.terminal_source, o.revision, o.settled_at
      FROM executor_run_outcomes o
      JOIN executor_sessions s ON s.source_session_id = o.source_session_id
      WHERE s.engine_key = ?
        AND o.terminal_source = 'broker_engine_exit'
        AND o.settled_at >= ?
      ORDER BY o.settled_at DESC, o.rowid DESC
      LIMIT 64
    `).all(String(engineKey || ''), cutoff).reverse().map(r => ({
      sourceSessionId: r.source_session_id,
      operationId: r.operation_id ?? null,
      runId: r.run_id,
      terminalKind: r.terminal_kind || 'interrupted',
      terminalSource: r.terminal_source || 'broker_engine_exit',
      waitingBackground: false,
      dbProbeState: 'idle',
      revision: r.revision ?? null,
    }));
  }

  function getExitRunOutcomesForQuery({ engineKey, runIds = [], operationIds = [], sessionIds = [] }) {
    const cleanRuns = [...new Set((Array.isArray(runIds) ? runIds : []).filter(v => typeof v === 'string' && v.length > 0))];
    const cleanOps = [...new Set((Array.isArray(operationIds) ? operationIds : []).filter(v => typeof v === 'string' && v.length > 0))];
    const cleanSessions = [...new Set((Array.isArray(sessionIds) ? sessionIds : []).filter(v => typeof v === 'string' && v.length > 0))];
    if (cleanRuns.length === 0 && cleanOps.length === 0 && cleanSessions.length === 0) return [];
    const clauses = [];
    const params = [String(engineKey || '')];
    if (cleanRuns.length > 0) {
      clauses.push(`o.run_id IN (${cleanRuns.map(() => '?').join(', ')})`);
      params.push(...cleanRuns);
    }
    if (cleanOps.length > 0) {
      clauses.push(`o.operation_id IN (${cleanOps.map(() => '?').join(', ')})`);
      params.push(...cleanOps);
    }
    if (cleanSessions.length > 0) {
      clauses.push(`o.source_session_id IN (${cleanSessions.map(() => '?').join(', ')})`);
      params.push(...cleanSessions);
    }
    // Exact unbounded lookup (NO 24h cutoff, NO 64-row limit) for Host's known pending/waiting runs!
    return db.prepare(`
      SELECT o.run_id, o.source_session_id, o.operation_id, o.terminal_kind, o.terminal_source, o.revision, o.settled_at
      FROM executor_run_outcomes o
      JOIN executor_sessions s ON s.source_session_id = o.source_session_id
      WHERE s.engine_key = ?
        AND (${clauses.join(' OR ')})
      ORDER BY o.settled_at ASC, o.rowid ASC
    `).all(...params).map(r => ({
      sourceSessionId: r.source_session_id,
      operationId: r.operation_id ?? null,
      runId: r.run_id,
      terminalKind: r.terminal_kind || 'interrupted',
      terminalSource: r.terminal_source || 'broker_engine_exit',
      waitingBackground: false,
      dbProbeState: 'idle',
      revision: r.revision ?? null,
    }));
  }

  function listPendingLateReceiptItems() {
    return db.prepare(`
      SELECT q.item_id, q.source_session_id, q.engine_key, q.state, q.operation_id
      FROM executor_queue q
      WHERE q.state IN ('unverified', 'confirmed_received')
      ORDER BY q.seq ASC
    `).all().map(r => ({
      itemId: r.item_id,
      sourceSessionId: r.source_session_id,
      engineKey: r.engine_key,
      state: r.state,
      operationId: r.operation_id,
    }));
  }

  function hasActiveRun(sourceSessionId, excludeOperationId = null) {
    if (!sourceSessionId) return false;
    const sess = stmtGetSession.get(sourceSessionId);
    if (!sess) return false;
    if (sess.phase !== 'running' && sess.phase !== 'waiting_background') return false;
    if (excludeOperationId && sess.active_operation_id === excludeOperationId) return false;
    return true;
  }

  /**
   * Cross-Broker SQLite settlement-pending fence (`P0-3`):
   * returns true whenever P2 has NOT yet committed settlement for `operationId`
   * (so even a second Broker sharing the same SQLite DB will NOT leak raw P1 result prematurely!).
   */
  function isSettlementPendingForOperation(sourceSessionId, operationId) {
    if (!sourceSessionId || !operationId) return false;
    const sess = stmtGetSession.get(sourceSessionId);
    if (
      sess
      && sess.active_operation_id === operationId
      && (sess.phase === 'running' || (sess.phase === 'waiting_background' && !sess.foreground_settled))
    ) {
      return true;
    }
    const item = stmtGetQueueItemByOp.get(operationId);
    // P0-3: Cover BOTH live active (`reserved`/`dispatching`) AND unconsumed late-receipt (`unverified`/`confirmed_received`)
    // items so NO Broker can leak raw P1 settled replies before P2 reconciles them into `waiting_background` or `terminal`!
    if (
      item
      && item.source_session_id === sourceSessionId
      && (item.state === 'reserved' || item.state === 'dispatching' || item.state === 'unverified' || item.state === 'confirmed_received')
    ) {
      return true;
    }
    return false;
  }

  /**
   * Lightweight session phase lookup for cross-Broker foreign waiting_background completion watches (`P0-3`).
   */
  function getSessionRunPhase(sourceSessionId) {
    if (!sourceSessionId) return null;
    const sess = stmtGetSession.get(sourceSessionId);
    if (!sess) return null;
    return {
      phase: sess.phase,
      activeRunId: sess.active_run_id ?? null,
      terminalKind: sess.terminal_kind ?? null,
      terminalSource: sess.terminal_source ?? null,
      dbProbeState: sess.db_probe_state ?? null,
      revision: sess.revision ?? null,
    };
  }

  /**
   * Returns `waiting_background` metadata when P2 has already committed `waiting_background` for `operationId`,
   * so cross-Broker replay emits `run_settled(waitingBackground: true)` BEFORE raw P1 result!
   */
  function getWaitingBackgroundInfoForOperation(sourceSessionId, operationId) {
    if (!sourceSessionId || !operationId) return null;
    const sess = stmtGetSession.get(sourceSessionId);
    if (!sess || sess.phase !== 'waiting_background' || sess.active_operation_id !== operationId) return null;
    return {
      runId: sess.active_run_id ?? null,
      dbProbeState: sess.db_probe_state ?? (sess.db_not_fully_idle ? 'active' : 'idle'),
      revision: sess.revision ?? null,
    };
  }

  /**
   * Immutable per-run terminal outcome lookup (`P0-3 #3`): returns the exact terminal outcome recorded
   * for `runId` even after subsequent runs (e.g. run B failing) have overwritten the session row!
   */
  function getRunOutcome(runId) {
    if (!runId) return null;
    const row = stmtGetRunOutcome.get(runId);
    if (!row) return null;
    return {
      runId: row.run_id,
      sourceSessionId: row.source_session_id,
      operationId: row.operation_id ?? null,
      terminalKind: row.terminal_kind,
      terminalSource: row.terminal_source,
      revision: row.revision,
      settledAt: row.settled_at,
    };
  }

  /**
   * Single-snapshot (`BEGIN DEFERRED`) foreign `waiting_background` watch lookup (`P0-3 #3`):
   * reads BOTH `executor_run_outcomes` AND `executor_sessions` atomically and NEVER defaults to `'completed'`
   * when no persisted terminal outcome exists for `runId`!
   */
  function getForeignRunWatchStatus(sourceSessionId, runId, operationId = null) {
    if (!sourceSessionId || !runId) return { settled: false, missing: true };
    return runInReadTx(() => {
      const outcome = stmtGetRunOutcome.get(runId);
      if (outcome) {
        return {
          settled: true,
          runId: outcome.run_id,
          terminalKind: outcome.terminal_kind,
          terminalSource: outcome.terminal_source,
          revision: outcome.revision,
          operationId: outcome.operation_id ?? null,
        };
      }
      const sess = stmtGetSession.get(sourceSessionId);
      if (!sess) {
        return { settled: false, missing: true };
      }
      if ((sess.phase === 'waiting_background' || sess.phase === 'running') && sess.active_run_id === runId) {
        return { settled: false, stillWaiting: true };
      }
      // P0 #3B: Follow pre-admission retry R1 -> R2 under the same `operationId`!
      if (operationId) {
        if (
          (sess.phase === 'waiting_background' || sess.phase === 'running')
          && sess.active_operation_id === operationId
          && sess.active_run_id
          && sess.active_run_id !== runId
        ) {
          return {
            settled: false,
            stillWaiting: true,
            replacedByRunId: sess.active_run_id,
            phase: sess.phase,
            revision: sess.revision ?? null,
            engineGeneration: sess.active_engine_generation ?? null,
          };
        }
        const opOutcome = db.prepare(`
          SELECT * FROM executor_run_outcomes
          WHERE source_session_id = ?
            AND operation_id = ?
          ORDER BY settled_at DESC, rowid DESC
          LIMIT 1
        `).get(sourceSessionId, operationId);
        if (opOutcome) {
          return {
            settled: true,
            runId: opOutcome.run_id,
            terminalKind: opOutcome.terminal_kind,
            terminalSource: opOutcome.terminal_source,
            revision: opOutcome.revision,
            operationId: opOutcome.operation_id ?? null,
          };
        }
        const qItem = stmtGetQueueItemByOp.get(operationId);
        if (qItem && (qItem.state === 'queued' || qItem.state === 'reserved' || qItem.state === 'dispatching')) {
          return { settled: false, stillWaiting: true };
        }
        if (qItem && (qItem.state === 'failed' || qItem.state === 'cancelled' || qItem.state === 'removed')) {
          return {
            settled: true,
            runId,
            terminalKind: qItem.state === 'failed' ? 'error' : 'aborted',
            terminalSource: qItem.state === 'removed'
              ? 'pre_admission_withdrawn'
              : (qItem.error_code === 'PRE_ADMISSION_RETRY_EXHAUSTED' ? 'pre_admission_retry_exhausted' : 'executor_queue_terminal'),
            revision: sess.revision ?? null,
            operationId: qItem.operation_id ?? operationId,
          };
        }
      }
      return {
        settled: false,
        stillWaiting: false,
        trackingLost: sess.pause_reason === 'broker_tracking_lost',
        phase: sess.phase,
      };
    });
  }

  /**
   * Returns the latest persisted terminal outcome for `(sourceSessionId, operationId)` (`P1` replay recovery).
   */
  function getLatestRunOutcomeForOperation(sourceSessionId, operationId) {
    if (!sourceSessionId || !operationId) return null;
    const row = db.prepare(`
      SELECT * FROM executor_run_outcomes
      WHERE source_session_id = ?
        AND operation_id = ?
      ORDER BY settled_at DESC
      LIMIT 1
    `).get(sourceSessionId, operationId);
    if (!row) return null;
    return {
      runId: row.run_id,
      sourceSessionId: row.source_session_id,
      operationId: row.operation_id ?? null,
      terminalKind: row.terminal_kind,
      terminalSource: row.terminal_source,
      revision: row.revision,
      settledAt: row.settled_at,
    };
  }

  /**
   * Returns true if:
   * (1) any non-foreign `running` OR `waiting_background` session still points to a dead/non-live `active_engine_generation` (`P0`, `P0-4`), OR
   * (2) any `waiting_background` session owned by ANOTHER Broker whose lease is now dead needs adoption (`P1-1`)!
   */
  function hasStaleNonLiveActiveSessions(liveEngineGenerations = new Set(), { activeLoadRunIds = null } = {}) {
    const now = Date.now();
    const activeGenRows = db.prepare(`
      SELECT source_session_id, owner_broker_id, active_engine_generation
      FROM executor_sessions
      WHERE phase IN ('running', 'waiting_background')
        AND active_engine_generation IS NOT NULL
    `).all();
    for (const r of activeGenRows) {
      if (isOwnedByOtherLiveBrokerInTx(r, now)) continue;
      if (!liveEngineGenerations.has(r.active_engine_generation)) {
        return true;
      }
    }
    // P1 #2/#3 (Round 14/15): Detect orphaned `reserved` sessions (`phase = 'running', active_engine_generation IS NULL`)
    // matching strictly by live waiter `activeLoadRunIds` (NOT `sessionId`, so cancelled A's in-flight load wire never masks orphan B!).
    const orphanReservedRows = db.prepare(`
      SELECT source_session_id, owner_broker_id, active_run_id
      FROM executor_sessions
      WHERE phase = 'running'
        AND active_engine_generation IS NULL
    `).all();
    for (const r of orphanReservedRows) {
      if (isOwnedByOtherLiveBrokerInTx(r, now)) continue;
      if (activeLoadRunIds instanceof Set && r.active_run_id && activeLoadRunIds.has(r.active_run_id)) continue;
      return true;
    }
    const foreignWaitingRows = db.prepare(`
      SELECT source_session_id, owner_broker_id
      FROM executor_sessions
      WHERE phase = 'waiting_background'
        AND (owner_broker_id IS NULL OR owner_broker_id != ?)
    `).all(brokerId);
    for (const r of foreignWaitingRows) {
      if (!isOwnedByOtherLiveBrokerInTx(r, now)) {
        return true;
      }
    }
    return false;
  }

  function close() {
    if (closed) return;
    releaseBrokerLease();
    closed = true;
    if (ownsDb) {
      try { db.close(); } catch {}
    }
  }

  function inferStartDispatchOutcomeInTx(sessRow, stored) {
    const targetItemId = stored?.startedItemId ?? stored?.dispatchedItemId ?? null;
    const startedRunId = typeof stored?.startedRunId === 'string' && stored.startedRunId ? stored.startedRunId : null;
    if (!targetItemId || !startedRunId) return null;

    const qRow = stmtGetQueueItem.get(targetItemId);
    const p1Op = qRow?.operation_id ? readLiveP1OperationInTx(qRow.operation_id) : null;
    const p1PostWrite = Boolean(
      p1Op
      && (p1Op.state === 'in_flight' || p1Op.state === 'settled' || p1Op.state === 'settled_oversized' || p1Op.state === 'confirmed_received'),
    );

    // 1. Check whether THIS exact `startedRunId` already reached a recorded terminal run outcome
    //    WITH post-write P1 proof (so pre-write cancel while `reserved` NEVER infers `dispatched: true`!).
    const runOutcomeRow = db.prepare('SELECT run_id, terminal_kind FROM executor_run_outcomes WHERE run_id = ? LIMIT 1').get(startedRunId);
    if (runOutcomeRow && p1PostWrite) {
      return { dispatched: true, deferred: false, inferredFromState: true };
    }

    // 2. If THIS exact `startedRunId` is STILL the session's active run:
    if (sessRow && sessRow.active_run_id === startedRunId) {
      if (qRow && qRow.state === 'reserved') {
        return { dispatched: false, deferred: true, inferredFromState: true };
      }
      // Post-write proof ONLY: `claimAndBindDispatch` commits `dispatching` + P1 `'writing'` BEFORE `stdin.write`!
      // Only a post-write P1 state bound to this exact `(engineGeneration, wireId)` proves `stdin.write` completed!
      if (
        p1PostWrite
        && (!sessRow.active_engine_generation || p1Op.engineGeneration === sessRow.active_engine_generation)
        && (sessRow.active_wire_id == null || p1Op.wireId === sessRow.active_wire_id)
      ) {
        return { dispatched: true, deferred: false, inferredFromState: true };
      }
      // Crashed between `claimAndBindDispatch` (`writing`) and `stdin.write` / `markInFlight`: genuinely indeterminate!
      return null;
    }

    // 3. Do NOT guess `engine_not_ready` when `qRow.state === 'queued'` and `recordOperateDispatchOutcome`
    //    was never recorded: `awaiting_initialize` ALSO rolls back to `queued` with `version + 1` and will
    //    auto-dispatch once initialize finishes! Stay indeterminate instead of falsely locking in `rejected`.
    return null;
  }

  function lookupOperationOutcome(rawSessionId, operationId, engineKey = null) {
    if (typeof operationId !== 'string' || operationId.length === 0) return null;
    return runInReadTx(() => {
      const { sessionKey: sourceSessionId } = resolveSessionKeyInDb(rawSessionId, engineKey);
      const row = db.prepare('SELECT source_session_id, action, result_json FROM executor_op_log WHERE operation_id = ? LIMIT 1').get(operationId);
      if (!row || row.source_session_id !== sourceSessionId) return { found: false };
      const stored = parseJsonSafe(row.result_json, {});
      let dispatchOutcome = stored.dispatchOutcome ?? null;
      if (row.action === 'start_item' && !dispatchOutcome) {
        const sessRow = stmtGetSession.get(sourceSessionId);
        dispatchOutcome = inferStartDispatchOutcomeInTx(sessRow, stored);
      }
      return {
        found: true,
        action: row.action,
        result: stored,
        ...(dispatchOutcome ? { dispatchOutcome } : {}),
      };
    });
  }

  function recordOperateDispatchOutcome(operationId, dispatch) {
    if (typeof operationId !== 'string' || operationId.length === 0) return false;
    return runInTx(() => {
      const row = db.prepare('SELECT result_json FROM executor_op_log WHERE operation_id = ? LIMIT 1').get(operationId);
      if (!row) return false;
      const prev = parseJsonSafe(row.result_json, {});
      const next = {
        ...prev,
        dispatchOutcome: {
          dispatched: Boolean(dispatch?.dispatched),
          deferred: Boolean(dispatch?.deferred),
          alreadySettled: Boolean(dispatch?.alreadySettled || dispatch?.reason === 'already_settled_reconciled'),
          alreadyClaimed: Boolean(dispatch?.alreadyClaimed || dispatch?.reason === 'already_claimed'),
          ...(typeof dispatch?.existingReceiptState === 'string' ? { existingReceiptState: dispatch.existingReceiptState } : {}),
          ...(typeof dispatch?.queueItemState === 'string' ? { queueItemState: dispatch.queueItemState } : {}),
          irreversible: Boolean(dispatch?.irreversible || dispatch?.reason === 'post_claim_write_error'),
          reason: typeof dispatch?.reason === 'string' ? dispatch.reason : null,
        },
      };
      db.prepare('UPDATE executor_op_log SET result_json = ? WHERE operation_id = ?').run(JSON.stringify(next), operationId);
      return true;
    });
  }

  function markSentConfirmed({
    sourceSessionId: rawSourceSessionId = undefined,
    sessionId: aliasSessionId = undefined,
    engineKey = null,
    runId = null,
    itemId = null,
  } = {}) {
    const raw = rawSourceSessionId ?? aliasSessionId;
    if (!raw) return { ok: false };
    return runInTx(() => {
      const { sessionKey: sourceSessionId } = resolveSessionKeyInDb(raw, engineKey);
      const sess = stmtGetSession.get(sourceSessionId);
      if (!sess) return { ok: false };
      if (runId && sess.active_run_id !== runId) return { ok: false };
      const targetItemId = itemId ?? sess.active_item_id;
      if (itemId && sess.active_item_id !== itemId) return { ok: false };
      if (targetItemId) {
        db.prepare('UPDATE executor_queue SET sent_confirmed = 1, updated_at = ? WHERE item_id = ?').run(Date.now(), targetItemId);
      }
      return { ok: true, confirmed: true };
    });
  }

  function releaseReservationBeforeWrite({
    sourceSessionId: rawSourceSessionId = undefined,
    sessionId: aliasSessionId = undefined,
    engineKey = null,
    runId = null,
    itemId,
    operationId = null,
    reason = null,
    errorCode = null,
    errorMessage = null,
    pauseQueue = true,
  }) {
    return runInTx(() => {
      const { sessionKey: sourceSessionId } = resolveSessionKeyInDb(rawSourceSessionId ?? aliasSessionId, engineKey);
      const item = stmtGetQueueItem.get(itemId);
      const sess = stmtGetSession.get(sourceSessionId);
      if (!item || !sess) return { ok: false, released: false, reason: 'not_found' };
      if (item.state === 'reserved') {
        const res = releaseReservedBeforeWrite({
          sourceSessionId,
          itemId,
          runId,
          retryable: true,
          errorCode: errorCode ?? reason ?? null,
          errorMessage,
        });
        if (res.released) {
          db.prepare('UPDATE executor_queue SET seq = COALESCE(original_seq, seq), original_seq = NULL, sent_confirmed = 0 WHERE item_id = ?').run(itemId);
          if (pauseQueue) {
            stmtSetAutoDrainPaused.run(1, 0, 'pre_admission_failure', Date.now(), sourceSessionId);
          }
        }
        return { ok: Boolean(res.released), ...res };
      }
      if (item.state === 'dispatching' && (!runId || sess.active_run_id === runId)) {
        const now = Date.now();
        stmtMarkQueueStateCas.run('queued', errorCode ?? reason ?? null, errorMessage ?? null, now, item.item_id, item.version);
        db.prepare('UPDATE executor_queue SET seq = COALESCE(original_seq, seq), original_seq = NULL, sent_confirmed = 0 WHERE item_id = ?').run(item.item_id);
        const pausedFlag = pauseQueue ? 1 : sess.auto_drain_paused;
        const pauseReason = pauseQueue ? 'pre_admission_failure' : (sess.pause_reason ?? null);
        stmtSetSessionIdleCas.run(pausedFlag, pauseReason, now, sourceSessionId, sess.writer_generation);
        return {
          ok: true,
          released: true,
          item: formatQueueRow(stmtGetQueueItem.get(item.item_id)),
          session: formatSessionRow(stmtGetSession.get(sourceSessionId)),
        };
      }
      return { ok: false, released: false, reason: `state_${item.state}` };
    });
  }

  function recordOpDispatchOutcome({ operationId, dispatchOutcome }) {
    return recordOperateDispatchOutcome(operationId, dispatchOutcome);
  }

  function getKnownRunOutcomes(runs = []) {
    const list = Array.isArray(runs) ? runs : [];
    if (list.length === 0) return [];
    const cleanRuns = [...new Set(list.map(r => r?.runId).filter(v => typeof v === 'string' && v.length > 0))];
    const cleanOps = [...new Set(list.map(r => r?.operationId).filter(v => typeof v === 'string' && v.length > 0))];
    const cleanSessions = [...new Set(list.map(r => r?.sourceSessionId).filter(v => typeof v === 'string' && v.length > 0))];
    if (cleanRuns.length === 0 && cleanOps.length === 0 && cleanSessions.length === 0) return [];
    const clauses = [];
    const params = [];
    if (cleanRuns.length > 0) {
      clauses.push(`o.run_id IN (${cleanRuns.map(() => '?').join(', ')})`);
      params.push(...cleanRuns);
    }
    if (cleanOps.length > 0) {
      clauses.push(`o.operation_id IN (${cleanOps.map(() => '?').join(', ')})`);
      params.push(...cleanOps);
    }
    if (cleanSessions.length > 0) {
      clauses.push(`o.source_session_id IN (${cleanSessions.map(() => '?').join(', ')})`);
      params.push(...cleanSessions);
    }
    return db.prepare(`
      SELECT o.run_id, o.source_session_id, s.native_session_id, o.operation_id, o.terminal_kind, o.terminal_source, o.revision, o.settled_at
      FROM executor_run_outcomes o
      LEFT JOIN executor_sessions s ON s.source_session_id = o.source_session_id
      WHERE ${clauses.join(' OR ')}
      ORDER BY o.settled_at ASC, o.rowid ASC
    `).all(...params).map(r => ({
      sourceSessionId: r.source_session_id,
      nativeSessionId: r.native_session_id ?? r.source_session_id,
      operationId: r.operation_id ?? null,
      runId: r.run_id,
      terminalKind: r.terminal_kind || 'completed',
      terminalSource: r.terminal_source || 'engine_confirmed',
      waitingBackground: false,
      revision: r.revision ?? null,
    }));
  }

  const wrappedEnqueue = returnErrorsAsValues
    ? (args) => {
        try {
          return enqueue(args);
        } catch (err) {
          return {
            ok: false,
            code: typeof err?.code === 'string' ? err.code : 'EXECUTOR_ERROR',
            error: err instanceof Error ? err.message : String(err),
          };
        }
      }
    : enqueue;

  const wrappedOperate = returnErrorsAsValues
    ? (args) => {
        try {
          return operate(args);
        } catch (err) {
          return {
            ok: false,
            code: typeof err?.code === 'string' ? err.code : 'EXECUTOR_ERROR',
            error: err instanceof Error ? err.message : String(err),
          };
        }
      }
    : operate;

  return {
    db,
    dbPath,
    brokerId,
    attachmentSpoolDir,
    schemaVersion: EXECUTOR_SCHEMA_VERSION,
    isClosed: () => closed,
    registerOrRenewLease,
    releaseBrokerLease,
    acquireSessionOwnership,
    hasActiveRun,
    isSettlementPendingForOperation,
    getWaitingBackgroundInfoForOperation,
    getSessionRunPhase,
    getRunOutcome,
    getKnownRunOutcomes,
    getLatestRunOutcomeForOperation,
    getForeignRunWatchStatus,
    hasStaleNonLiveActiveSessions,
    enqueue: wrappedEnqueue,
    seedLegacyUnverifiedItem,
    bindNativeUserAnchor,
    listNativeUserBindings,
    claimDirectPrompt,
    claimAndBindDispatch,
    markSentConfirmed,
    releaseReservedBeforeWrite,
    releaseReservationBeforeWrite,
    releaseOnPreAdmissionRejection,
    onPromptSettled,
    updateBackgroundTasks,
    onEngineExited,
    recoverOnBrokerStart,
    listOwnedWaitingBackgroundSessions,
    sourceBackgroundTasks(sessionId) {
      return parseJsonSafe(stmtGetSession.get(sessionId)?.background_wait_json, []);
    },
    recordSourceTask(sessionId, generation, task) {
      return runInTx(() => {
        const row = stmtGetSession.get(sessionId);
        if (!row?.active_run_id || row.owner_broker_id !== brokerId || row.active_engine_generation !== generation) return;
        const tasks = parseJsonSafe(row.background_wait_json, []);
        const known = tasks.find(t => t.id === task.id);
        const next = [...tasks.filter(t => t.id !== task.id), { ...known, ...task }];
        stmtUpdateSessionBgTasksSource.run(JSON.stringify(next), row.db_not_fully_idle, row.db_probe_state, Date.now(), sessionId, row.active_run_id);
      });
    },
    onSourceBackgroundObserved,
    reserveReadyForEngine,
    reconcileUnverifiedItem,
    markCancelDispatched,
    requestDirectCancel,
    operate: wrappedOperate,
    recordOperateDispatchOutcome,
    recordOpDispatchOutcome,
    lookupOperationOutcome,
    getSnapshot,
    listWaitingBackgroundSessions,
    listRunningSessionDetails,
    listWaitingBackgroundSessionDetails,
    hasUnreconciledSessionsForGeneration,
    listRecentExitRunOutcomes,
    getExitRunOutcomesForQuery,
    listPendingLateReceiptItems,
    close,
  };
}
