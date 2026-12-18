# SPEC-001 Event notifier

Status: accepted 2026-11-04 (owner: "Build first consumer") · ADR-0008 consumer #1

## Problem

ADR-0008 M1–M5 put domain events on Kafka (payment, knowledge, intake), but the only reader is the
lake sink. Nothing acts on an event, so the owner still learns about a payment or a failed intake by
looking. The first consumer turns selected commerce and intake events into Telegram messages.

## Behaviour

| Event | Topic | Message |
|---|---|---|
| `payment.intent.succeeded` | `commerce.events.v1` | 💰 amount (minor units → major; zero-decimal currencies as is), provider, intent id |
| `credits.topup.mismatch`, `credits.topup.refunded` | `commerce.events.v1` | ⚠️ amount and reason when available, with short top-up and account or payment references |
| `intake.intake.failed`, `intake.intake.rejected` | `data.ingest.v1` | ⚠️ intake key, domain/dataset, attempt, error code |

An event alerts only when it arrives on the topic in its row (`TOPIC_TYPES` in `rules.py`; `credits.topup.mismatch` and `credits.topup.refunded` from platform-credits also come on `commerce.events.v1`): the type is set by the publisher, so a payment or refund type on `data.ingest.v1` is ignored. Every other event is read, counted as ignored and committed. A body that is not a JSON object is
counted as invalid and committed (it can never succeed); so is a matching event whose fields cannot be rendered (for example a payment without an amount), so one bad event never blocks the group.

## Guarantees

- Consumer group `event-notifier`, its own SASL user with READ on the two topics only.
- The broker must acknowledge the next offset after the selected delivery adapter acknowledges
  the notification. A delivery failure stops the run before commit and the next run retries it.
- Direct Telegram delivery is at-least-once. A crash after delivery or an uncertain commit can
  produce a duplicate on restart.
- In outbox mode, Communication acknowledges durable enqueue with HTTP 202 and a JSON receipt
  containing the message UUID and the requested channel, recipient, and body. A missing or invalid
  receipt leaves the offset available for retry with the same key. An accepted replay can return
  a row whose delivery status has changed. The idempotency key binds topic, event type, envelope ID,
  and Telegram recipient. A republished envelope at another offset reuses the same row. For older
  events without an envelope ID, the fallback key binds topic, partition, offset, and recipient,
  so it covers replay at the original offset.
- `event-notifier init-group` pins a fresh group at the topic ends. A scheduled run stops with
  `consumer offset unavailable` if a committed position is missing or outside the retained range.
- Each run drains until 5 s idle or 240 s, then exits; a run that cannot join the group in 30 s fails.

## Operations

- `.github/workflows/notify.yml`, dispatched by platform-jobs-worker job `event-notifier` at :58 (after
  the intake :53 and knowledge :55 relays). End-to-end latency is up to one hour, bounded by the
  hourly relays.
- Heartbeat `event-notifier` (3 h) on the uptime Worker alerts on a failed or missing run.
- Optional error reports: repository secret `SENTRY_DSN` (Sentry project `platform-event-notifier`).
  Each error that ends a run is captured and flushed before exit; empty = off (`src/event_notifier/_sentry.py`).
- For `consumer offset unavailable`, compare the group's committed positions with each affected
  partition's low and high watermarks. Use `init-group` for a verified new group only. For an
  existing group, agree on a bounded replay or a documented gap with the data owner before changing
  offsets. For `commit failed`, inspect group and broker health and account for possible duplicates.
- Public log: counts and an error class only. Secrets: Infisical `/aiven` (`KAFKA_EVENT_NOTIFIER_*`)
  and `/telegram` (`TELEGRAM_NOTI_*`), copied to repository secrets `NOTIFIER_*`.

### Outbox rollout

1. Register the Identity service client `event-notifier` with a dedicated actor and the workspace
   drained by `communication-worker`. Restrict it to audience `communication-api` and scope
   `messages:write`. Set `NOTIFIER_IDENTITY_ORIGIN` to the issuer's HTTPS origin,
   `NOTIFIER_GATEWAY_ORIGIN` to the HTTPS gateway origin, and
   `NOTIFIER_IDENTITY_PRIVATE_KEY_PEM` as a repository secret. The notifier uses OpenSSL to
   sign the assertion and obtains one short-lived token for each run that needs it.
2. Verify the Communication API and worker have a configured Telegram adapter for the intended
   bot and workspace. Set `NOTIFIER_TELEGRAM_CHAT_ID` to a numeric chat ID. In staging, publish
   one synthetic alert twice and verify one outbox row
   and one provider attempt. Repeat with the HTTP response interrupted after enqueue and verify
   that Kafka advances only when a retry gets HTTP 202 with a matching receipt. Confirm worker
   delivery alerting and verify that the total delay meets the one-hour notification SLO.
   The current 30-minute worker cadence can add delay after the hourly notifier.
3. Enable `NOTIFIER_DELIVERY_MODE=outbox` after those checks. The notifier heartbeat then covers
   consumption and enqueue. Use Communication's worker status to track delivery, especially
   `uncertain`, `dead` and `suppressed` rows. `enqueued` counts acknowledged requests including
   accepted replays. For HTTP 409, reconcile the stored job and the replay payload before
   advancing the affected Kafka position.
4. For rollback, pause notifier dispatch and reconcile pending or uncertain outbox rows and
   committed Kafka positions before switching the variable to `telegram` and resuming.

## Tests

`tests/test_rules.py` covers message rendering and `tests/test_consumer.py` covers the drain loop.
`tests/test_kafka_offsets.py` covers broker acknowledgements and safe error messages.
`tests/test_kafka_delivery.py` uses librdkafka's loopback test broker to read the committed position
from a separate consumer, confirm that a failed delivery is retried, and verify that an uninitialised
group reports its missing offsets. The test receives delivery attempts in memory.
`tests/test_outbox.py` covers key stability, the HTTPS request and receipt contracts,
and the Identity assertion signature and scope.
