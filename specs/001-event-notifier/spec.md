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
- At-least-once: the broker must acknowledge the next offset for the delivered record. A send
  failure stops the run before its commit, so the next run retries it. A crash after delivery or
  an uncertain commit can produce a duplicate on restart.
- `event-notifier init-group` pins a fresh group at the topic ends. A scheduled run stops with
  `consumer offset unavailable` if a committed position is missing or outside the retained range.
- Each run drains until 5 s idle or 240 s, then exits; a run that cannot join the group in 30 s fails.

## Operations

- `.github/workflows/notify.yml`, dispatched by platform-jobs-worker job `event-notifier` at :58 (after
  the intake :53 and knowledge :55 relays). End-to-end latency is up to one hour, bounded by the
  hourly relays.
- Heartbeat `event-notifier` (3 h) on the uptime Worker alerts on a failed or missing run.
- For `consumer offset unavailable`, compare the group's committed positions with each affected
  partition's low and high watermarks. Use `init-group` for a verified new group only. For an
  existing group, agree on a bounded replay or a documented gap with the data owner before changing
  offsets. For `commit failed`, inspect group and broker health and account for possible duplicates.
- Public log: counts and an error class only. Secrets: Infisical `/aiven` (`KAFKA_EVENT_NOTIFIER_*`)
  and `/telegram` (`TELEGRAM_NOTI_*`), copied to repository secrets `NOTIFIER_*`.

## Tests

`tests/test_rules.py` covers message rendering and `tests/test_consumer.py` covers the drain loop.
`tests/test_kafka_offsets.py` covers broker acknowledgements and safe error messages.
`tests/test_kafka_delivery.py` uses librdkafka's loopback test broker to read the committed position
from a separate consumer, confirm that a failed delivery is retried, and verify that an uninitialised
group reports its missing offsets. The test receives delivery attempts in memory.
