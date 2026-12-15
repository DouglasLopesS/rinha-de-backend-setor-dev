# Backend de eventos

Execute os comandos em `backend/` com Node.js 24 LTS. Use `node server.js` com as variáveis do ambiente ou copie `.env.example` para `.env`, ajuste os valores e execute `node --env-file=.env server.js`.

## Máquina B · 192.168.0.134

Na preparação manual de uma base nova, aplique `schema.sql` e habilite WAL no arquivo local que será usado pela aplicação.

```sh
sqlite3 ./treinamento.sqlite < schema.sql
sqlite3 ./treinamento.sqlite 'PRAGMA journal_mode = WAL;'
ROLE=writer DB_PATH=./treinamento.sqlite PORT=3000 node server.js
```

O esquema usa `eventos` para reservar o `trace_id` global, `contatos` para as chaves únicas, `protocolos` para as sessões de atendimento e `mensagens` para o conteúdo. Um índice parcial permite um único protocolo aberto por contato.

`journal_mode=WAL` persiste no arquivo. `synchronous=FULL` e `foreign_keys=ON` valem por conexão, inclusive para conexões de manutenção abertas separadamente. A aplicação verifica os valores nas duas conexões na partida. O binário oficial do Node.js 24 usa `FULL` como padrão do SQLite, e `DatabaseSync` abre com chaves estrangeiras habilitadas por padrão. Se o runtime tiver outros padrões, use um runtime que abra as conexões com os valores exigidos. Os comandos anteriores preparam somente o arquivo e o esquema.

## Máquina A · 192.168.0.125

```sh
ROLE=client WRITER_URL=http://192.168.0.134:3000 PORT=3000 node server.js
```

Use a URL base do balanceador para `POST /eventos` e `GET /auditoria`. As origens diretas na rede são `http://192.168.0.125:3000` e `http://192.168.0.134:3000`. A auditoria aceita `tipo=contatos`, `tipo=protocolos` ou `tipo=mensagens`. Reenvie o `proximo_cursor` no parâmetro `cursor` até receber `null`.

## Variáveis de ambiente

| Variável | Padrão | Uso |
| --- | --- | --- |
| `ROLE` | Obrigatória | `client` em A ou `writer` em B |
| `PORT` | `3000` | Porta HTTP |
| `DB_PATH` | Obrigatória em B | Caminho do arquivo SQLite existente |
| `WRITER_URL` | Obrigatória em A | Origem HTTP da máquina B |
| `FORWARD_SECRET` | Desativada | Segredo opcional compartilhado por A e B, com 32 a 128 caracteres base64url. Permite a B aproveitar a validação feita por A em tráfego interno. |
| `UPSTREAM_MAX_SOCKETS` | `256` | Limite de sockets de A para B, limitado também por `MAX_IN_FLIGHT` |
| `UPSTREAM_SOCKET_REPORT_MS` | `0` | Intervalo em milissegundos para A registrar a contagem e o p99 de tempo até atribuição de socket aos POSTs encaminhados. `0` desativa. |
| `MAX_BATCH_SIZE` | `64` | Máximo de eventos por transação em B |
| `BATCH_WAIT_MS` | `0` | Janela opcional em milissegundos quando o escritor está ocioso |
| `MAX_QUEUE_SIZE` | `2048` | Máximo de eventos esperando um lote em B, além do lote em andamento |
| `MAX_BODY_BYTES` | `16384` | Limite do corpo JSON, em bytes, nas duas máquinas |
| `MAX_IN_FLIGHT` | `2048` | Limite de requisições simultâneas por instância. O limite de conexões de entrada é o dobro desse valor. |
| `MAX_AUDIT_IN_FLIGHT` | `8` | Limite de consultas e respostas de auditoria pendentes em B |

Para variar os lotes, reinicie B com `MAX_BATCH_SIZE` igual a `1`, `8`, `16`, `32`, `64`, `128` ou `256`. Quando o worker termina uma transação, o próximo lote disponível segue imediatamente.

Para aproveitar a validação de A, configure o mesmo `FORWARD_SECRET` no `.env` das duas máquinas. Para medir a espera em A, defina `UPSTREAM_SOCKET_REPORT_MS=10000`. O p99 inclui a espera até o Node atribuir um socket, inclusive a fila do agente quando o pool satura. Ele exclui a espera pela resposta de B e os pedidos cancelados antes de receber um socket.

## Rodada com a base vazia

Com as instâncias paradas e depois de confirmar o caminho da base da rodada, limpe os dados manualmente em B.

```sh
sqlite3 ./treinamento.sqlite <<'SQL'
PRAGMA foreign_keys = ON;
PRAGMA synchronous = FULL;
BEGIN IMMEDIATE;
DELETE FROM mensagens;
DELETE FROM protocolos;
DELETE FROM contatos;
DELETE FROM eventos;
COMMIT;
SQL
```
