CREATE TABLE contatos (
    id INTEGER PRIMARY KEY,
    chave_contato TEXT NOT NULL UNIQUE
) STRICT;

CREATE TABLE protocolos (
    id INTEGER PRIMARY KEY,
    contato_id INTEGER NOT NULL REFERENCES contatos(id),
    status TEXT NOT NULL CHECK (status IN ('aberto', 'fechado'))
) STRICT;

CREATE UNIQUE INDEX protocolos_abertos ON protocolos(contato_id)
    WHERE status = 'aberto';

CREATE TABLE eventos (
    trace_id TEXT PRIMARY KEY
) STRICT, WITHOUT ROWID;

CREATE TABLE mensagens (
    id INTEGER PRIMARY KEY,
    trace_id TEXT NOT NULL UNIQUE REFERENCES eventos(trace_id),
    protocolo_id INTEGER NOT NULL REFERENCES protocolos(id),
    texto TEXT NOT NULL
) STRICT;
