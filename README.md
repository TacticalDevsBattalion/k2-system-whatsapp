# WhatsApp API Gateway

REST gateway over WhatsApp for K2: send messages and files, list chats, and publish inbound
messages to RabbitMQ. Since **2.0.0** it is written in Go on [whatsmeow](https://github.com/tulir/whatsmeow):
the gateway is a linked device speaking WhatsApp's own protocol over a websocket — no browser,
no Puppeteer, no WhatsApp Web build to pin.

| | 1.x (whatsapp-web.js) | 2.x (whatsmeow) |
|---|---|---|
| Runtime | Node + headless Chromium | one static Go binary |
| Image | ~430 MB | ~55 MB |
| Memory | 2–4 GiB limit, OOMs | ~10–30 MiB |
| Session | LocalAuth on a RWO volume | Postgres (`whatsmeow_*` tables) |
| Inbound delivery | reconcile scan, ≤ 1000 messages / chat after a restart | outbox in Postgres, written before WhatsApp's ack |
| Breaks when WhatsApp Web changes | yes (`messageId`, media prep, `getChats`) | no |

## API (unchanged from 1.x)

Swagger UI at **`GET /docs`**, raw spec at `GET /openapi.json` (both honour `PATH_BASE`).

- `POST /messages/send`, `POST /messages/send-with-files` — to a phone number (JSON with base64 files / multipart).
- `POST /messages/chat/send`, `POST /messages/chat/send-with-files` — to a chat id; the only way to reach a group.
  `quotedMessageId` sends a reply; `idempotencyKey` makes a retry safe (200 `deduplicated` replay, 409 while in flight).
- `POST /messages/chat/edit` `{chatId, messageId, message}`, `POST /messages/chat/revoke` `{chatId, messageId}` (2.4.0)
  — edit the text or caption of a message this gateway sent, or delete it for everyone; `messageId` is what the send
  answered. WhatsApp shows an edit only within 15 minutes of the send (`422 WA_EDIT_WINDOW_PASSED` after that) and
  deletes for everyone within about two days (`422 WA_REVOKE_WINDOW_PASSED`); someone else's message is
  `403 WA_NOT_OWN_MESSAGE`, one the gateway doesn't know `404 WA_MESSAGE_NOT_FOUND`. `idempotencyKey` as in a send.
- `GET /chats` — chat ids (`@g.us`, `@c.us`, `@lid`, `@newsletter`, `status@broadcast`) with names and whether the
  forward allowlist takes them.
- `GET /health` (liveness, always 200), `GET /health/owner` (readiness: 200 on the replica that owns the session),
  `GET /ready` (200 only when a send can go out).
- Session: `GET /session`, `POST /session/login`, `POST /session/logout`, `GET /session/qr` (302 → `GET /qr`, PNG),
  and new in 2.0 `POST /session/pair-code` `{phoneNumber}` — link with an 8-character code typed on the phone.
  While no device is linked, a fresh QR is issued by itself whenever the previous one expires (2.1.0), also
  after WhatsApp unlinks the device; only `POST /session/logout` leaves the gateway logged out until the next login.

Paths, bodies, status codes and error codes (`WA_NOT_LOGGED_IN`, `WA_NOT_READY`, `WA_CHAT_ID_INVALID`,
`WA_CHAT_NOT_FOUND`, `WA_NUMBER_NOT_FOUND`, `WA_SEND_FAILED`, `WA_SEND_IN_FLIGHT`, `BAD_ATTACHMENT`,
`VALIDATION_ERROR`) are those of 1.x. Ids keep the whatsapp-web.js spelling: one-to-one chats are `<number>@c.us`
(`@s.whatsapp.net` is accepted), message ids are `<fromMe>_<chat>_<id>[_<participant>]`. A `quotedMessageId`
this gateway has never seen (for instance one recorded by 1.x) is sent unquoted, as 1.x did with one WhatsApp
could not find.

`404 WA_CHAT_NOT_FOUND` on a group means WhatsApp says the group does not exist or the account is not in it.
When WhatsApp does not answer the group lookup (a rate limit, a timeout), the send answers `503 WA_NOT_READY`
with `Retry-After`: retry it. The joined-groups list is kept 10 minutes, and the last one is used while a failed
refresh backs off (15 s doubling to 5 min).

No endpoint requires a token: keep the gateway on the internal network.

## Журнал дій (`k2.audit`, з 2.3.0)

Кожен запит — одна ECS-подія рядком JSON у stdout (`k2security.Audit` з `kk-security-lib/go`, spec §10) →
Filebeat → `sec-k2audit-*` → Варта: хто, коли, що, статус, тіло запиту (секрети — `***`), тіло відповіді при
≥ 400, причина відмови, паніка зі стеком. Адаптер стоїть у `internal/api/server.go` (`Handler()`) прямо над
`ServeMux`, після зняття `PATH_BASE` (маршрут — шаблон мультиплексора); налаштування — `internal/api/audit.go`.

- **Хто:** шлюз без входу, тож особа — заголовок `X-K2-Caller: <сервіс>` від самого викликача
  (`user.name = service:<сервіс>`, «не перевірено»); без нього — анонімно з `source.ip` (под або останній запис
  `X-Forwarded-For` від ingress). `K2_ENVIRONMENT` → `service.environment`.
- **`NoteAudit`:** `message.send` (адресат, `to_kind` number/chat, `type` text/media, `message_length`, файли,
  `quoted_message_id`, `idempotency_key`, після відправки `chat_id`/`message_id` чи `deduplicated`; для multipart —
  ще `message`), `message.edit`/`message.revoke` (чат, `message_id`, довжина нового тексту, ключ), `session.login`/`logout`/`pair_code`/`qr_view`, `chats.list` (`count`); причини відмов — у `fail()`
  (`failReason`), `ownerOr503`, валідації, 409 «в дорозі».
- **Не пишуться:** `/health`, `/health/*`, `/ready`, `/docs…`, `/openapi.json`, `OPTIONS`, `HEAD`.
- `POST /k2-security/audit` — дії сторінки (лише з `X-K2-Caller`, інакше 401).
- Модуль приватний. Образ і локально в LAN — з Nexus, без GitHub: `GOPROXY=https://k2:8081/repository/go-k2,https://k2:8081/repository/go-proxy`
  і `GONOSUMDB=github.com/TacticalDevsBattalion/*` (go-k2 — приватні модулі організації, їх публікує
  k2-jenkins-lib `deploy/go-modules.sh`; go-proxy — проксі proxy.golang.org). Поза LAN — `GOPRIVATE=github.com/TacticalDevsBattalion/*`
  і доступ до репо. GitHub Actions — deploy key лише на читання `kk-security-lib`, секрет `K2_GO_MODULES_SSH_KEY`.

## RabbitMQ events (unchanged from 1.x)

Durable **headers** exchange `RABBITMQ_EXCHANGE`, headers `chatId` and `event`, JSON body:

| `event` | when | extra fields | AMQP `messageId` |
|---|---|---|---|
| `created` | a new inbound message | — | `<id>` |
| `edited` | the sender edited it | `body` (new), `previousBody`, `editedAt` | `<id>:edited:<editedAtMs>` |
| `deleted` | deleted for everyone | `body`/`type` of the original, `deletedAt` | `<id>:deleted` |

Common fields: `event, id, chatId, from, author (groups and status), body, type, timestamp, hasMedia`. `type`
uses the whatsapp-web.js names (`chat`, `image`, `video`, `audio`, `ptt`, `document`, `sticker`, `location`,
`vcard`, `poll_creation`, …). Only `RABBITMQ_CHAT_IDS` chats are published (empty = all). Messages the account
itself sends are not published, as in 1.x.

**Delivery is at-least-once and lossless.** The message and the event owed for it are written to Postgres in one
transaction *before* WhatsApp is acked (whatsmeow `SynchronousAck`); a pump publishes the outbox in order with
publisher confirms and marks each event only once the broker has confirmed it. A broker outage, a missing
`RABBITMQ_URL` or a restart delays events, never drops them. While the gateway is down, WhatsApp keeps the
messages for the linked device and delivers them on reconnect; there is no per-chat cap.

## Running several replicas

Only one process may drive a WhatsApp device (a second connection replaces the first). Every replica serves HTTP,
but only the holder of a Postgres **session advisory lock** (keyed by `WHATSAPP_CLIENT_ID`) connects WhatsApp and
drains the outbox; readiness is true only there. When the owner stops, a standby takes over in about a second
(measured: 1.1 s). This is why `DATABASE_URL` must reach Postgres directly, not through pgbouncer in transaction mode.

**Preferred nodes** (2.5.0). The session keys live in Postgres, and every send makes many round trips to it, so the
owner should run next to the database. With `OWNER_PREFERRED_NODES` set (and `NODE_NAME` from the downward API), a
standby on a preferred node marks itself with a second advisory lock while it waits. A replica on another node does
not take a free lock while such a standby exists (unless it has failed to start for `OWNER_PREFERRED_GRACE_MS`), and
an owner on another node hands the session over once a preferred standby has waited `OWNER_HANDOVER_AFTER_MS` — the
usual stop (work first, then the lock), no QR. After a grace takeover it does not hand over again for
`OWNER_HANDOVER_COOLDOWN_MS`. Empty list: all replicas are equal.

**Postgres going away** (a CNPG primary restart or switchover) does not stop the process (2.1.2). At start the
first connection is retried for `DATABASE_CONNECT_RETRY_MS`. Only temporary errors are retried: refused or reset
connections, timeouts, DNS, SQLSTATE `08…` and `57P01`–`57P03`. A wrong password, a missing database or a
certificate that does not verify fail at once. When the owner lock's connection dies at run time, the session is
paused: readiness drops, WhatsApp is disconnected, the outbox pump stops, and sends answer `503 WA_NOT_READY`.
The lock is then taken again on a fresh connection, and the session resumes from Postgres with no new QR. Nothing
is sent or published before that, so two owners never overlap. If Postgres stays away longer than
`DATABASE_OUTAGE_MAX_MS`, the process exits for Kubernetes to restart it.

## Configuration

| Variable | Default | |
|---|---|---|
| `DATABASE_URL` | — (required) | Postgres DSN; tables go to the role's `search_path` |
| `K2_ENVIRONMENT` | `development` | `service.environment` in the `k2.audit` journal (`prod` in `k8s/`) |
| `PORT`, `PATH_BASE`, `LOG_LEVEL` | `3000`, `""`, `info` | `PATH_BASE` is stripped like ASP.NET `UsePathBase` |
| `API_DOCS_ORIGIN` | `""` | exact origin of the API docs site (`https://api-docs.kub.k2.lan`): CORS with credentials for it only, on the API routes (not `/docs`, `/openapi.json`); empty = no CORS |
| `WHATSAPP_CLIENT_ID` | `default` | names the session and its owner lock |
| `OWNER_PREFERRED_NODES`, `NODE_NAME` | `""`, — | nodes the session should live on (comma-separated) and this pod's node; empty list = off |
| `OWNER_PREFERRED_GRACE_MS`, `OWNER_HANDOVER_AFTER_MS`, `OWNER_HANDOVER_COOLDOWN_MS` | 60000, 10000, 600000 | defer to a preferred standby; hand over after it waited; no handover after a grace takeover |
| `DATABASE_CONNECT_RETRY_MS`, `DATABASE_OUTAGE_MAX_MS` | 60000, 300000 | how long Postgres may be away at start; at run time, before the process exits |
| `WHATSAPP_MESSAGE_DELAY_MS` | `3000` | minimum gap between outbound messages |
| `WHATSAPP_LOGIN_WAIT_MS` | `60000` | how long `POST /session/login` waits for a QR |
| `WHATSAPP_DEVICE_NAME` | `K2 WhatsApp Gateway` | shown on the phone under Linked devices |
| `WHATSAPP_HISTORY_RETENTION_SEC` | `604800` | messages and published events are kept this long |
| `IDEMPOTENCY_TTL_MS`, `IDEMPOTENCY_IN_FLIGHT_TIMEOUT_MS` | 7 d, 5 min | key lifetime; when an unfinished claim is taken over |
| `RABBITMQ_URL`, `RABBITMQ_EXCHANGE`, `RABBITMQ_CHAT_IDS` | —, `whatsapp.messages`, all | unset URL = events wait in the outbox |
| `RABBITMQ_RECONNECT_DELAY_MS`, `RABBITMQ_CONNECT_TIMEOUT_MS`, `RABBITMQ_PUBLISH_BATCH` | 5000, 10000, 100 | |

1.x variables for Chromium, Puppeteer, the WhatsApp Web build, reconcile and backfill are ignored.

## Development

```bash
go test ./...                                   # unit tests
WA_TEST_DATABASE_URL=postgres://wa_reader:…@localhost:5432/whatsapp \
WA_TEST_RABBITMQ_URL=amqp://guest:guest@localhost:5672/ \
  go test -race -tags integration ./...         # + outbox, owner lock, idempotency against real services
DATABASE_URL=postgres://… go run ./cmd/wa-reader  # then open /qr and scan it
docker build --add-host k2:10.20.50.25 --pull -t wa-reader .   # Go modules from Nexus (go-k2 + go-proxy)
```

Layout: `cmd/wa-reader` (start order, shutdown), `internal/api` (REST, OpenAPI, Swagger UI embedded),
`internal/wa` (whatsmeow session, inbound, sends, chats), `internal/store` (Postgres: migrations, outbox, cache,
idempotency, owner lock), `internal/owner` (owner loop: pause on a lost lock, take it again, resume),
`internal/dbretry` (which Postgres errors are worth retrying, backoff), `internal/rabbit` (outbox pump),
`internal/ids` (1.x id dialect).

Version: `VERSION` (baked into the binary); release notes: `changelog/`.
