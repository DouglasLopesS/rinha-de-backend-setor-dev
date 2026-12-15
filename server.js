'use strict';

const http = require('node:http');
const { timingSafeEqual } = require('node:crypto');
const { once } = require('node:events');
const { join } = require('node:path');
const { createHistogram } = require('node:perf_hooks');
const { pathToFileURL } = require('node:url');
const { Worker } = require('node:worker_threads');

const { ROLE, DB_PATH, WRITER_URL, FORWARD_SECRET } = process.env;
const port = integer('PORT', 3000, 1, 65535);
const maxBody = integer('MAX_BODY_BYTES', 16384, 1, 4194304);
const maxActive = integer('MAX_IN_FLIGHT', 2048, 1, 65536);
const utf8 = new TextDecoder('utf-8', { fatal: true });
const firstRow = -(1n << 63n);
const lastRow = (1n << 63n) - 1n;

let upstream, agent, writer, auditor;
let socketWait;
let active = 0;
let stopping = false;
let writes, maxBatch, batchDelay, batchTimer;
let head = 0;
let queued = 0;
let inFlight;
let maxAudit, auditId = 0, activeAudit = 0;
const audits = new Map();
const workers = [];

const server = http.createServer({
  keepAliveTimeout: 30000,
  requestTimeout: 15000,
  headersTimeout: 10000,
  connectionsCheckingInterval: 1000,
}, handle);
server.maxConnections = maxActive * 2;

start().catch(async (error) => {
  console.error(error.message);
  process.exitCode = 1;
  await Promise.all(workers.map((worker) => worker.terminate()));
});

async function start() {
  let reportInterval = 0;
  if (FORWARD_SECRET !== undefined && !/^[A-Za-z0-9_-]{32,128}$/.test(FORWARD_SECRET)) {
    throw new Error('FORWARD_SECRET deve ter de 32 a 128 caracteres base64url');
  }
  if (ROLE === 'client') {
    if (!WRITER_URL) throw new Error('WRITER_URL deve ser a origem HTTP da máquina B');
    upstream = new URL(WRITER_URL);
    if (upstream.protocol !== 'http:' || upstream.href !== `${upstream.origin}/`) {
      throw new Error('WRITER_URL deve ser a origem HTTP da máquina B');
    }
    const maxSockets = integer('UPSTREAM_MAX_SOCKETS', 256, 1, 65536);
    reportInterval = integer('UPSTREAM_SOCKET_REPORT_MS', 0, 0, 3600000);
    agent = new http.Agent({ keepAlive: true, maxSockets: Math.min(maxSockets, maxActive) });
  } else if (ROLE === 'writer') {
    if (!DB_PATH) throw new Error('DB_PATH deve apontar para o arquivo SQLite existente');
    const uri = pathToFileURL(DB_PATH).href;
    writes = new Array(integer('MAX_QUEUE_SIZE', 2048, 1, 65536));
    maxBatch = integer('MAX_BATCH_SIZE', 64, 1, 65536);
    batchDelay = integer('BATCH_WAIT_MS', 0, 0, 1000);
    maxAudit = integer('MAX_AUDIT_IN_FLIGHT', 8, 1, 65536);
    writer = await startWorker(`${uri}?mode=rw`, false, acknowledge, failWrites);
    auditor = await startWorker(`${uri}?mode=ro`, true, finishAudit, failAudits);
  } else {
    throw new Error('ROLE deve ser client ou writer');
  }
  await once(server.listen(port), 'listening');
  if (reportInterval > 0) startSocketReport(reportInterval);
  process.once('SIGINT', shutdown);
  process.once('SIGTERM', shutdown);
  server.on('error', (error) => {
    console.error(error.message);
    process.exitCode = 1;
    shutdown();
  });
  console.log(`${ROLE} na porta ${port}`);
}

async function startWorker(uri, readOnly, receive, fail) {
  const worker = new Worker(join(__dirname, 'writer.js'), { workerData: { uri, readOnly } });
  workers.push(worker);
  await once(worker, 'message');
  worker.on('message', receive);
  worker.on('error', (error) => console.error(error.message));
  worker.on('exit', (code) => {
    if (code === 0 && stopping) return;
    fail();
    console.error(`Worker SQLite encerrou com código ${code}`);
    process.exitCode = 1;
    shutdown();
  });
  return worker;
}

function integer(name, fallback, min, max) {
  const value = Number(process.env[name] ?? fallback);
  if (!Number.isInteger(value) || value < min || value > max) {
    throw new Error(`${name} deve ser um inteiro entre ${min} e ${max}`);
  }
  return value;
}

async function handle(req, res) {
  if (stopping || active >= maxActive) return reject(req, res, 503);
  active++;
  res.once('close', () => {
    active--;
    if (stopping) server.closeIdleConnections();
  });

  const query = req.url.indexOf('?');
  const path = query === -1 ? req.url : req.url.slice(0, query);
  if (path === '/' && req.method === 'GET') {
    const message = ROLE === 'client' ? 'API A iniciada' : 'API B iniciada';
    res.setHeader('Content-Type', 'application/json; charset=utf-8');
    res.setHeader('Cache-Control', 'no-store');
    return send(res, 200, JSON.stringify({ message }));
  }
  if (path === '/auditoria' && req.method === 'GET') {
    if (upstream) forward(req, res);
    else audit(req, res, query);
    return;
  }
  if (path !== '/eventos' || req.method !== 'POST') return reject(req, res, 404);
  if (!/^application\/json(?:\s*;|\s*$)/i.test(req.headers['content-type'] ?? '')) {
    return reject(req, res, 415);
  }
  if (Number(req.headers['content-length']) > maxBody) return reject(req, res, 413);

  let body;
  let event;
  try {
    body = await readBody(req);
    if (body === null) return reject(req, res, 413);
    event = JSON.parse(utf8.decode(body));
  } catch {
    return send(res, 400);
  }
  if ((!writer || !trusted(req.headers['x-forward-secret'])) && !validEvent(event)) {
    return send(res, 400);
  }
  if (res.destroyed) return;
  if (upstream) forward(req, res, body);
  else enqueue(res, event);
}

async function readBody(req) {
  const chunks = [];
  let size = 0;
  for await (const chunk of req.iterator({ destroyOnReturn: false })) {
    size += chunk.length;
    if (size > maxBody) return null;
    chunks.push(chunk);
  }
  return chunks.length === 1 ? chunks[0] : Buffer.concat(chunks, size);
}

function validEvent(event) {
  return event !== null && validKey(event.trace_id) && validKey(event.chave_contato) &&
    (event.tipo === 'encerramento' || (event.tipo === 'mensagem' &&
      typeof event.texto === 'string' && event.texto.isWellFormed()));
}

function validKey(value) {
  return typeof value === 'string' && value.length > 0 && value.isWellFormed();
}

const secret = FORWARD_SECRET && Buffer.from(FORWARD_SECRET);

function trusted(value) {
  if (!secret || typeof value !== 'string' || value.length !== secret.length) return false;
  const received = Buffer.from(value);
  return received.length === secret.length && timingSafeEqual(received, secret);
}

function startSocketReport(interval) {
  socketWait = createHistogram();
  setInterval(() => {
    const { count } = socketWait;
    if (count === 0) return;
    const p99 = (socketWait.percentile(99) / 1e6).toFixed(3);
    socketWait.reset();
    console.log(JSON.stringify({ metric: 'upstream_socket_assignment', count, p99_ms: Number(p99) }));
  }, interval).unref();
}

function forward(req, res, body) {
  const headers = body ? { 'content-type': 'application/json', 'content-length': body.length } : {};
  if (body && FORWARD_SECRET) headers['x-forward-secret'] = FORWARD_SECRET;
  const started = body && socketWait ? process.hrtime.bigint() : undefined;
  const outgoing = http.request(upstream, {
    path: req.url,
    method: req.method,
    agent,
    headers,
    signal: AbortSignal.timeout(15000),
  }, (incoming) => {
    res.statusCode = incoming.statusCode;
    if (stopping) res.setHeader('Connection', 'close');
    for (const name of ['content-type', 'content-length']) {
      if (incoming.headers[name] !== undefined) res.setHeader(name, incoming.headers[name]);
    }
    incoming.on('error', () => res.destroy());
    incoming.pipe(res);
  });
  if (started !== undefined) {
    outgoing.once('socket', () => {
      const elapsed = process.hrtime.bigint() - started;
      socketWait.record(elapsed || 1n);
    });
  }
  outgoing.on('error', () => {
    if (res.headersSent) res.destroy();
    else {
      res.removeHeader('Content-Type');
      res.removeHeader('Content-Length');
      send(res, 502);
    }
  });
  res.once('close', () => {
    if (!res.writableFinished) outgoing.destroy();
  });
  outgoing.end(body);
}

function enqueue(res, { tipo, trace_id, chave_contato, texto }) {
  if (!writer || queued === writes.length) return send(res, 503);
  const event = { tipo, trace_id, chave_contato, texto: tipo === 'mensagem' ? texto : undefined };
  writes[(head + queued++) % writes.length] = { res, event };
  if (inFlight) return;
  if (batchDelay === 0 || queued >= maxBatch || stopping) dispatch();
  else if (!batchTimer) batchTimer = setTimeout(dispatch, batchDelay);
}

function dispatch() {
  clearTimeout(batchTimer);
  batchTimer = undefined;
  if (!writer || inFlight || queued === 0) return;
  const count = Math.min(queued, maxBatch);
  const events = new Array(count);
  inFlight = new Array(count);
  for (let i = 0; i < count; i++) {
    const { res, event } = writes[head];
    writes[head] = undefined;
    head = (head + 1) % writes.length;
    events[i] = event;
    inFlight[i] = res;
  }
  queued -= count;
  writer.postMessage(events);
}

function acknowledge(status) {
  const responses = inFlight;
  inFlight = undefined;
  dispatch();
  for (let i = 0; i < responses.length; i++) {
    send(responses[i], typeof status === 'number' ? status : status[i]);
  }
  closeWriterWhenDrained();
}

function failWrites() {
  writer = undefined;
  clearTimeout(batchTimer);
  for (const res of inFlight ?? []) send(res, 503);
  inFlight = undefined;
  for (const item of writes) {
    if (item) send(item.res, 503);
  }
  writes.fill(undefined);
  queued = 0;
}

function audit(req, res, query) {
  const params = new URLSearchParams(query === -1 ? '' : req.url.slice(query + 1));
  const table = params.get('tipo');
  if (table !== 'contatos' && table !== 'protocolos' && table !== 'mensagens') return send(res, 400);
  const cursor = params.get('cursor');
  const firstId = cursor === null ? firstRow : afterCursor(cursor);
  if (firstId === null) return send(res, 400);
  if (!auditor || activeAudit >= maxAudit) return send(res, 503);
  activeAudit++;
  const id = ++auditId;
  const pending = { res, closed: false };
  audits.set(id, pending);
  res.once('close', () => {
    pending.closed = true;
    if (!audits.has(id)) activeAudit--;
  });
  auditor.postMessage([id, table, firstId]);
}

function afterCursor(cursor) {
  if (!/^[A-Za-z0-9_-]{2,27}$/.test(cursor)) return null;
  const decoded = Buffer.from(cursor, 'base64url');
  const text = decoded.toString();
  if (decoded.toString('base64url') !== cursor || !/^(?:0|-?[1-9][0-9]*)$/.test(text)) return null;
  const id = BigInt(text);
  return id >= firstRow && id < lastRow ? id + 1n : null;
}

function finishAudit([id, body]) {
  const { res, closed } = audits.get(id);
  audits.delete(id);
  if (closed) {
    activeAudit--;
    return;
  }
  if (res.destroyed) return;
  if (body === null) return send(res, 500);
  res.setHeader('Content-Type', 'application/json; charset=utf-8');
  send(res, 200, body);
}

function failAudits() {
  auditor = undefined;
  for (const id of audits.keys()) finishAudit([id, null]);
}

function send(res, status, body) {
  if (res.destroyed) return;
  if (stopping) res.setHeader('Connection', 'close');
  res.statusCode = status;
  res.end(body);
}

function reject(req, res, status) {
  res.setHeader('Connection', 'close');
  send(res, status);
  req.resume();
}

let closeWriter = false;

function shutdown() {
  if (stopping) return;
  stopping = true;
  dispatch();
  server.close(() => {
    agent?.destroy();
    auditor?.postMessage(null);
    closeWriter = true;
    closeWriterWhenDrained();
  });
}

function closeWriterWhenDrained() {
  if (closeWriter && writer && !inFlight && queued === 0) {
    writer.postMessage(null);
    writer = undefined;
  }
}
