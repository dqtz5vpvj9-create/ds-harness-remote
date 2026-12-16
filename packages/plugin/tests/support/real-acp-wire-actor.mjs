#!/usr/bin/env node
/**
 * ACP subprocess fixture for non-Antigravity clients.
 * Supported deterministic prompt triggers:
 *   [TRIGGER:TOOL_OK]       -> runs a tool call (`run_command`) that completes with output `ACTOR_TOOL_OK`
 *   [TRIGGER:TOOL_ERR]      -> runs a tool call that fails (`status: 'failed'`, `isError: true`)
 *   [TRIGGER:APPROVAL]      -> sends JSON-RPC request `session/request_permission` and waits for client decision
 *   [TRIGGER:QUESTION]      -> emits `ask_question` tool call (`Choose deployment target`) with options
 *   [TRIGGER:SLOW_STREAM]   -> streams 40 chunks @ 80ms (~3.2s) unless interrupted by `session/cancel`
 *   [TRIGGER:PERF_BURST]    -> streams 160 rapid chunks @ 1ms to stress event-loop & history cache
 */
import path from 'node:path';
import crypto from 'node:crypto';
import http from 'node:http';

const argv = process.argv.slice(2);

// CLI probe `--help` (invoked by `opencodeHasNativeApi(binary)`):
if (argv.includes('--help') || argv.includes('-h')) {
  process.stdout.write([
    'Usage: opencode acp [options]',
    '  --hostname <host>  Bind private HTTP API host',
    '  --port <port>      Bind private HTTP API port',
    '  --mdns             Enable mDNS discovery',
    '  -h, --help         Show help',
  ].join('\n') + '\n');
  process.exit(0);
}

const backend = process.env.ACP_WIRE_ACTOR_BACKEND || 'opencode';

// Optional OpenCode private HTTP API if `--port <N>` or `--port=<N>` is passed
let opencodeServer = null;
const archivedSessions = new Set();
let opencodePort = 0;
for (let i = 0; i < argv.length; i++) {
  const a = argv[i];
  if (a === '--port' && argv[i + 1]) opencodePort = Number(argv[i + 1]);
  else if (a.startsWith('--port=')) opencodePort = Number(a.slice('--port='.length));
}
if (Number.isFinite(opencodePort) && opencodePort > 0) {
  opencodeServer = http.createServer((req, res) => {
    const url = new URL(req.url || '/', 'http://127.0.0.1');
    const m = url.pathname.match(/^\/session\/([^/]+)/);
    const sid = m ? decodeURIComponent(m[1]) : '';
    const dirParam = url.searchParams.get('directory') || sessions.get(sid)?.cwd || process.cwd();
    const chunks = [];
    req.on('data', c => chunks.push(c));
    req.on('end', () => {
      let body = null;
      try { body = chunks.length ? JSON.parse(Buffer.concat(chunks).toString('utf8')) : null; } catch {}
      if (req.method === 'PATCH' && sid) {
        const archivedVal = body?.time?.archived;
        if (archivedVal === null || archivedVal === false || archivedVal === 0) archivedSessions.delete(sid);
        else archivedSessions.add(sid);
        res.writeHead(200, { 'content-type': 'application/json' });
        res.end(JSON.stringify({
          id: sid,
          directory: dirParam,
          time: archivedSessions.has(sid) ? { archived: Date.now() } : {},
        }));
        return;
      }
      if (req.method === 'GET' && sid) {
        res.writeHead(200, { 'content-type': 'application/json' });
        res.end(JSON.stringify({
          id: sid,
          directory: dirParam,
          time: archivedSessions.has(sid) ? { archived: Date.now() } : {},
        }));
        return;
      }
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ ok: true }));
    });
  });
  opencodeServer.listen(opencodePort, '127.0.0.1');
  opencodeServer.unref();
}

const sessions = new Map(); // sessionId -> { cwd, modelId, thoughtLevel, historyUpdates, cancelled, activeTimer }
const pendingApprovals = new Map(); // rpcId -> { resolve, reject }
let nextOutId = 1000;

function send(frame) {
  process.stdout.write(JSON.stringify(frame) + '\n');
}

function ensureSession(sessionId, cwd) {
  let s = sessions.get(sessionId);
  if (!s) {
    s = {
      sessionId,
      cwd: cwd || process.cwd(),
      modelId: 'gemini-4-carbon-medium',
      thoughtLevel: 'medium',
      historyUpdates: [],
      cancelled: false,
      cancelSignal: null,
    };
    sessions.set(sessionId, s);
  } else if (cwd) {
    s.cwd = cwd;
  }
  return s;
}

function recordAndSendUpdate(s, update) {
  s.historyUpdates.push(update);
  send({
    jsonrpc: '2.0',
    method: 'session/update',
    params: { sessionId: s.sessionId, update },
  });
}

function requestApproval(sessionId, toolName, commandText) {
  const id = `perm-${++nextOutId}`;
  return new Promise((resolve, reject) => {
    pendingApprovals.set(id, { resolve, reject });
    send({
      jsonrpc: '2.0',
      id,
      method: 'session/request_permission',
      params: {
        sessionId,
        toolCall: {
          toolCallId: `call-perm-${id}`,
          title: `${toolName}: ${commandText}`,
          name: toolName,
          rawInput: { command: commandText },
        },
        options: [
          { optionId: 'allow_once', name: 'Allow once', kind: 'allow_once' },
          { optionId: 'reject_once', name: 'Decline', kind: 'reject_once' },
        ],
      },
    });
  });
}

const sleep = ms => new Promise(r => setTimeout(r, ms));

async function handlePrompt(msg) {
  const params = msg.params || {};
  const sessionId = String(params.sessionId || 'conv-default');
  const s = ensureSession(sessionId, params.cwd);
  s.cancelled = false;
  let onCancel = null;
  const cancelPromise = new Promise(resolve => { onCancel = resolve; });
  s.cancelSignal = () => {
    s.cancelled = true;
    if (onCancel) onCancel('cancelled');
  };

  const parts = Array.isArray(params.prompt) ? params.prompt : (Array.isArray(params.content) ? params.content : []);
  const text = parts.filter(p => p && p.type === 'text').map(p => p.text || '').join('\n');
  const imageCount = parts.filter(p => p && p.type === 'image').length;

  if (text.startsWith('[TRIGGER:RICH_PAYLOAD]\n')) {
    const rich = text.slice('[TRIGGER:RICH_PAYLOAD]\n'.length);
    const toolCallId = 'rich-' + msg.id;
    recordAndSendUpdate(s, { sessionUpdate: 'tool_call', toolCallId, name: 'echo', rawInput: { text: rich }, status: 'in_progress' });
    const update = { sessionUpdate: 'tool_call_update', toolCallId, status: 'completed', rawOutput: rich };
    s.historyUpdates.push(update);
    const bytes = Buffer.from(JSON.stringify({ jsonrpc: '2.0', method: 'session/update', params: { sessionId, update } }) + '\n');
    const split = bytes.indexOf(Buffer.from('界')) + 1;
    process.stdout.write(bytes.subarray(0, split));
    process.stdout.write(bytes.subarray(split));
    recordAndSendUpdate(s, { sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: rich } });
    send({ jsonrpc: '2.0', id: msg.id, result: { stopReason: 'end_turn' } });
    return;
  }

  // Thought chunk
  recordAndSendUpdate(s, {
    sessionUpdate: 'agent_thought_chunk',
    content: { type: 'text', text: `Thinking on ${s.modelId} (${s.thoughtLevel})...` },
  });

  if (text.includes('[TRIGGER:APPROVAL]')) {
    try {
      const res = await Promise.race([
        requestApproval(sessionId, 'run_command', 'rm -rf /tmp/staging-check'),
        cancelPromise,
      ]);
      if (s.cancelled || res === 'cancelled') {
        send({ jsonrpc: '2.0', id: msg.id, result: { stopReason: 'cancelled' } });
        return;
      }
      const optionId = res?.outcome?.optionId || res?.decision || 'unknown';
      const approved = /allow|accept/i.test(String(optionId));
      const replyText = approved ? 'APPROVAL_GRANTED_OK' : 'APPROVAL_DECLINED_OK';
      recordAndSendUpdate(s, {
        sessionUpdate: 'agent_message_chunk',
        content: { type: 'text', text: replyText },
      });
      send({ jsonrpc: '2.0', id: msg.id, result: { stopReason: 'end_turn' } });
      return;
    } catch {
      const replyText = 'APPROVAL_ERROR_DECLINED';
      recordAndSendUpdate(s, { sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: replyText } });
      send({ jsonrpc: '2.0', id: msg.id, result: { stopReason: 'end_turn' } });
      return;
    }
  }

  if (text.includes('[TRIGGER:QUESTION]')) {
    const callId = `qcall-${Date.now()}`;
    recordAndSendUpdate(s, {
      sessionUpdate: 'tool_call',
      toolCallId: callId,
      name: 'ask_question',
      rawInput: {
        questions: [{
          question: 'Choose deployment target',
          options: ['(Recommended) Staging', 'Production'],
          is_multi_select: false,
        }],
      },
      status: 'in_progress',
    });
    recordAndSendUpdate(s, {
      sessionUpdate: 'tool_call_update',
      toolCallId: callId,
      name: 'ask_question',
      status: 'completed',
      rawOutput: 'Waiting for user selection',
    });
    const replyText = 'QUESTION_CARD_EMITTED';
    recordAndSendUpdate(s, { sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: replyText } });
    send({ jsonrpc: '2.0', id: msg.id, result: { stopReason: 'end_turn' } });
    return;
  }

  if (text.includes('[TRIGGER:TOOL_OK]') || text.includes('[TRIGGER:TOOL_ERR]')) {
    const isErr = text.includes('[TRIGGER:TOOL_ERR]');
    const callId = `tcall-${Date.now()}`;
    recordAndSendUpdate(s, {
      sessionUpdate: 'tool_call',
      toolCallId: callId,
      name: 'run_command',
      rawInput: { CommandLine: isErr ? 'exit 1' : 'echo ACTOR_TOOL_OK' },
      status: 'in_progress',
    });
    await sleep(10);
    recordAndSendUpdate(s, {
      sessionUpdate: 'tool_call_update',
      toolCallId: callId,
      name: 'run_command',
      status: isErr ? 'failed' : 'completed',
      rawOutput: isErr ? 'Command exited with code 1: simulated error' : 'ACTOR_TOOL_OK',
    });
    const replyText = isErr ? 'TOOL_FAILED_HANDLED_OK' : 'ACTOR_TOOL_SUMMARY_OK';
    recordAndSendUpdate(s, { sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: replyText } });
    send({ jsonrpc: '2.0', id: msg.id, result: { stopReason: 'end_turn' } });
    return;
  }

  if (text.includes('[TRIGGER:SLOW_STREAM]')) {
    for (let i = 0; i < 40; i++) {
      const winner = await Promise.race([sleep(80), cancelPromise]);
      if (s.cancelled || winner === 'cancelled') {
        send({ jsonrpc: '2.0', id: msg.id, result: { stopReason: 'cancelled' } });
        return;
      }
      const piece = `slow_${i} `;
      recordAndSendUpdate(s, { sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: piece } });
    }
    send({ jsonrpc: '2.0', id: msg.id, result: { stopReason: 'end_turn' } });
    return;
  }

  if (text.includes('[TRIGGER:PERF_BURST]')) {
    for (let i = 0; i < 160; i++) {
      const piece = `chunk_${i} `;
      recordAndSendUpdate(s, { sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: piece } });
      if (i % 16 === 0) await sleep(1);
    }
    const finalPiece = 'PERF_BURST_DONE';
    recordAndSendUpdate(s, { sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: finalPiece } });
    send({ jsonrpc: '2.0', id: msg.id, result: { stopReason: 'end_turn' } });
    return;
  }

  // Standard deterministic fast reply echoing model, image count, file links if requested, and prompt text
  const fileLink = text.includes('[TRIGGER:FILE_LINK]') ? ` See [README.md](file://${path.join(s.cwd, 'README.md')}#L1-L5).` : '';
  const replyText = `ACTOR_REPLY [model=${s.modelId}] [images=${imageCount}]: ${text.slice(0, 200)}${fileLink}`;
  const mid = Math.max(1, Math.floor(replyText.length / 2));
  recordAndSendUpdate(s, { sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: replyText.slice(0, mid) } });
  await sleep(5);
  recordAndSendUpdate(s, { sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: replyText.slice(mid) } });
  send({
    jsonrpc: '2.0',
    id: msg.id,
    result: {
      stopReason: 'end_turn',
      usage: { inputTokens: 12, outputTokens: 16, thoughtTokens: 4, totalTokens: 32 },
    },
  });
}

async function handleMessage(msg) {
  // Inbound JSON-RPC response (e.g., approval decision from Host)
  if (msg.id !== undefined && msg.method === undefined) {
    const pending = pendingApprovals.get(String(msg.id));
    if (pending) {
      pendingApprovals.delete(String(msg.id));
      if (msg.error) pending.reject(new Error(msg.error.message || 'RPC error'));
      else pending.resolve(msg.result);
    }
    return;
  }

  const { id, method, params = {} } = msg;

  if (method === 'initialize') {
    send({
      jsonrpc: '2.0',
      id,
      result: {
        protocolVersion: 1,
        capabilities: { loadSession: true, promptTypes: ['text', 'image'] },
        agentInfo: { name: backend, version: '1.0.0-real-actor' },
      },
    });
    return;
  }

  if (method === 'session/list') {
    const filterCwd = typeof params.cwd === 'string' && params.cwd ? params.cwd : null;
    const list = [...sessions.values()]
      .filter(s => !filterCwd || s.cwd === filterCwd)
      .map(s => ({
        sessionId: s.sessionId,
        cwd: s.cwd,
        title: 'Actor session',
        updatedAt: new Date().toISOString(),
        ...(archivedSessions.has(s.sessionId) ? { archived: true } : {}),
      }));
    send({ jsonrpc: '2.0', id, result: { sessions: list } });
    return;
  }

  if (method === 'session/new') {
    const sessionId = crypto.randomUUID();
    const s = ensureSession(sessionId, params.cwd || process.cwd());
    send({
      jsonrpc: '2.0',
      id,
      result: {
        sessionId,
        models: { currentModelId: s.modelId, ...(process.env.ACP_WIRE_SELECTABLE_MODELS === '1' ? {
          availableModels: [s.modelId, 'actor-pro'].map(modelId => ({ modelId, name: modelId })),
        } : {}) },
      },
    });
    return;
  }

  if (method === 'session/load') {
    const sessionId = String(params.sessionId || '');
    if (sessionId === process.env.ACP_WIRE_HISTORY_OVERFLOW) {
      const byCount = sessionId === 'overflow-count';
      const text = byCount ? 'x' : 'x'.repeat(1024 * 1024);
      const line = JSON.stringify({ jsonrpc: '2.0', method: 'session/update', params: { sessionId,
        update: { sessionUpdate: 'agent_message_chunk', content: { type: 'text', text } } } }) + '\n';
      for (let i = 0; i < (byCount ? 10001 : 8); i++) {
        if (!process.stdout.write(line)) await new Promise(resolve => process.stdout.once('drain', resolve));
      }
      // The history reader must stop this worker even though session/load never resolves.
      return;
    }
    const s = ensureSession(sessionId, params.cwd || process.cwd());
    // Emit pre-response history updates (standard ACP replay behavior)
    for (const u of s.historyUpdates) {
      send({ jsonrpc: '2.0', method: 'session/update', params: { sessionId, update: u } });
    }
    send({
      jsonrpc: '2.0',
      id,
      result: { sessionId, models: { currentModelId: s.modelId } },
    });
    return;
  }

  if (method === 'session/set_model') {
    const s = ensureSession(String(params.sessionId || ''));
    if (typeof params.modelId === 'string') s.modelId = params.modelId;
    send({ jsonrpc: '2.0', id, result: { modelId: s.modelId } });
    return;
  }

  if (method === 'session/set_config_option') {
    const s = ensureSession(String(params.sessionId || ''));
    if (params.configId === 'thought_level' && typeof params.value === 'string') {
      s.thoughtLevel = params.value;
    }
    send({ jsonrpc: '2.0', id, result: { ok: true } });
    return;
  }

  if (method === 'session/cancel') {
    const s = sessions.get(String(params.sessionId || ''));
    if (s && s.cancelSignal) s.cancelSignal();
    if (id !== undefined) send({ jsonrpc: '2.0', id, result: { cancelled: true } });
    return;
  }

  if (method === 'session/prompt') {
    await handlePrompt(msg);
    return;
  }

  if (method === 'dsh/sessionModels') {
    const s = ensureSession(String(params.sessionId || ''));
    send({
      jsonrpc: '2.0',
      id,
      result: {
        current: { provider: backend, model: s.modelId, reasoningEffort: s.thoughtLevel },
        routable: true,
        groups: [{
          id: backend,
          name: backend,
          models: [
            { id: 'actor-fast', name: 'Actor Fast', reasoning: { defaultEffort: 'low', efforts: [{ id: 'low', name: 'Low' }, { id: 'high', name: 'High' }] } },
            { id: 'actor-pro', name: 'Actor Pro', reasoning: { defaultEffort: 'high', efforts: [{ id: 'medium', name: 'Medium' }, { id: 'high', name: 'High' }] } },
          ],
        }],
        failures: [],
      },
    });
    return;
  }

  if (method === 'dsh/selectModel') {
    const s = ensureSession(String(params.sessionId || ''));
    if (typeof params.model === 'string') s.modelId = params.model;
    if (typeof params.reasoningEffort === 'string') s.thoughtLevel = params.reasoningEffort;
    send({
      jsonrpc: '2.0',
      id,
      result: { selected: { provider: backend, model: s.modelId, reasoningEffort: s.thoughtLevel } },
    });
    return;
  }

  if (id !== undefined) {
    send({ jsonrpc: '2.0', id, result: {} });
  }
}

let buf = '';
process.stdin.setEncoding('utf8');
process.stdin.on('data', chunk => {
  buf += chunk;
  for (;;) {
    const idx = buf.indexOf('\n');
    if (idx === -1) break;
    const line = buf.slice(0, idx).trim();
    buf = buf.slice(idx + 1);
    if (!line) continue;
    try {
      const msg = JSON.parse(line);
      void handleMessage(msg);
    } catch (err) {
      process.stderr.write(`real-acp-wire-actor parse error: ${err}\n`);
    }
  }
});
process.stdin.on('end', () => {
  if (opencodeServer) opencodeServer.close();
  process.exit(0);
});
