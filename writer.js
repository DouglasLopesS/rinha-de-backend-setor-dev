'use strict';

const { DatabaseSync } = require('node:sqlite');
const { parentPort, workerData } = require('node:worker_threads');

const { uri, readOnly } = workerData;
const db = new DatabaseSync(uri, { readOnly });

if (db.prepare('PRAGMA journal_mode').get().journal_mode !== 'wal' ||
    db.prepare('PRAGMA synchronous').get().synchronous !== 2 ||
    db.prepare('PRAGMA foreign_keys').get().foreign_keys !== 1) {
  throw new Error('SQLite exige journal_mode=WAL, synchronous=FULL e foreign_keys=ON');
}

parentPort.on('message', (job) => {
  if (job === null) {
    db.close();
    parentPort.close();
    return;
  }
  parentPort.postMessage(processJob(job));
});

const processJob = readOnly ? prepareAudit() : prepareWriter();
parentPort.postMessage('ready');

function prepareWriter() {
  const begin = db.prepare('BEGIN IMMEDIATE');
  const commit = db.prepare('COMMIT');
  const rollback = db.prepare('ROLLBACK');
  const reserve = prepare('INSERT INTO eventos VALUES (?) ON CONFLICT(trace_id) DO NOTHING');
  const findContact = prepare(`
    SELECT c.id AS contato_id, p.id AS protocolo_id FROM contatos c
    LEFT JOIN protocolos p ON p.contato_id = c.id AND p.status = 'aberto'
    WHERE c.chave_contato = ?
  `);
  const addContact = prepare(`
    INSERT INTO contatos (chave_contato) VALUES (?) RETURNING id
  `);
  const addProtocol = prepare(`
    INSERT INTO protocolos (contato_id, status) VALUES (?, 'aberto') RETURNING id
  `);
  const addMessage = prepare('INSERT INTO mensagens (trace_id, protocolo_id, texto) VALUES (?, ?, ?)');
  const close = prepare(`
    UPDATE protocolos SET status = 'fechado' WHERE status = 'aberto'
      AND contato_id = (SELECT id FROM contatos WHERE chave_contato = ?)
  `);

  function apply({ tipo, trace_id, chave_contato, texto }) {
    if (reserve.run(trace_id).changes === 0n) return;
    if (tipo === 'encerramento') {
      close.run(chave_contato);
      return;
    }
    const contact = findContact.get(chave_contato);
    const contactId = contact?.contato_id ?? addContact.get(chave_contato).id;
    const protocolId = contact?.protocolo_id ?? addProtocol.get(contactId).id;
    addMessage.run(trace_id, protocolId, texto);
  }

  function transact(events, start, end) {
    try {
      begin.run();
      for (let i = start; i < end; i++) apply(events[i]);
      commit.run();
      return 200;
    } catch (error) {
      if (db.isTransaction) rollback.run();
      const code = error.errcode & 255;
      if (code === 19) return 422; // SQLITE_CONSTRAINT
      if (code === 5 || code === 6) return 503; // SQLITE_BUSY ou SQLITE_LOCKED
      return 500;
    }
  }

  function replayRange(events, results, start, end) {
    const status = transact(events, start, end);
    if (status !== 422 || end - start === 1) {
      results.fill(status, start, end);
      return;
    }
    const middle = start + Math.floor((end - start) / 2);
    replayRange(events, results, start, middle);
    replayRange(events, results, middle, end);
  }

  return (events) => {
    const status = transact(events, 0, events.length);
    if (status !== 422 || events.length === 1) return status;
    // Após rollback por restrição, confirma os sublotes válidos em ordem.
    const results = new Array(events.length);
    const middle = Math.floor(events.length / 2);
    replayRange(events, results, 0, middle);
    replayRange(events, results, middle, events.length);
    return results;
  };
}

function prepare(sql) {
  const statement = db.prepare(sql);
  statement.setReadBigInts(true);
  return statement;
}

function prepareAudit() {
  const columns = {
    contatos: ['CAST(id AS TEXT) AS id', ['chave_contato']],
    protocolos: ['CAST(id AS TEXT) AS id, CAST(contato_id AS TEXT) AS contato_id', ['status']],
    mensagens: ['CAST(id AS TEXT) AS id, CAST(protocolo_id AS TEXT) AS protocolo_id', ['trace_id', 'texto']],
  };
  // A leitura de TEXT pelo driver pode truncar valores em NUL.
  const decoder = new TextDecoder(db.prepare('PRAGMA encoding').get().encoding, { ignoreBOM: true });
  const statements = new Map();
  for (const [table, [ids, texts]] of Object.entries(columns)) {
    const bytes = texts.map((field) => `CAST(${field} AS BLOB) AS ${field}`).join(', ');
    const query = db.prepare(`
      SELECT ${ids}, ${bytes} FROM ${table} WHERE ${table}.id >= ? ORDER BY ${table}.id LIMIT 1001
    `);
    statements.set(table, { query, texts });
  }

  return ([id, table, firstId]) => {
    try {
      const { query, texts } = statements.get(table);
      const registros = query.all(firstId);
      let proximo_cursor = null;
      if (registros.length === 1001) {
        registros.pop();
        proximo_cursor = Buffer.from(registros[999].id).toString('base64url');
      }
      for (const row of registros) {
        for (const field of texts) row[field] = decoder.decode(row[field]);
      }
      return [id, JSON.stringify({ registros, proximo_cursor })];
    } catch {
      return [id, null];
    }
  };
}
