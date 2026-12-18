# platform-event-notifier

The first [ADR-0008](https://github.com/bookchaowalit/architecture-docs/blob/main/docs/architecture/decisions/ADR-0008-messaging-queue-and-event-broker.md)
consumer that acts on events: consumer group `event-notifier` reads `commerce.events.v1` and
`data.ingest.v1` on the Aiven Kafka service and sends a Telegram message for

- `payment.intent.succeeded` (amount, provider, intent id),
- `credits.topup.mismatch` and `credits.topup.refunded` (payment reconciliation alerts), and
- an intake that ends `failed` or `rejected` (key, domain/dataset, attempt, error code).

Behaviour, guarantees and operations: [specs/001-event-notifier/spec.md](specs/001-event-notifier/spec.md).

## Run

```bash
uv sync --frozen --all-extras
.venv/bin/pytest
NOTIFIER_KAFKA_BOOTSTRAP=… NOTIFIER_KAFKA_CA_PEM=… NOTIFIER_KAFKA_USERNAME=… NOTIFIER_KAFKA_PASSWORD=… \
NOTIFIER_TELEGRAM_BOT_TOKEN=… NOTIFIER_TELEGRAM_CHAT_ID=… .venv/bin/event-notifier run
```

`event-notifier init-group` pins a fresh group at the topic ends, leaves a fully committed group
alone, and reports an error when only some partitions have committed offsets. A scheduled run
reports `consumer offset unavailable` for a missing or expired offset and `commit failed` if
the broker fails to confirm the exact position. See the spec for recovery steps.

Production runs come from `.github/workflows/notify.yml`, dispatched hourly at :58 UTC by the
platform-jobs-worker job `event-notifier`; heartbeat `event-notifier` on the uptime Worker.
Set `SENTRY_DSN` to also report each error that ends a run to Sentry; unset, nothing is sent.

The workflow defaults to direct Telegram delivery. Set the repository variable
`NOTIFIER_DELIVERY_MODE=outbox` after following the [rollout checks](specs/001-event-notifier/spec.md#outbox-rollout).
Outbox mode commits Kafka offsets after Communication returns HTTP 202 with a message UUID and
matching channel, recipient, and body. The run counts those acknowledgements as `enqueued`.
The Communication worker delivers to Telegram separately.

To add a rule, add a branch to `render()` in `src/event_notifier/rules.py`, its event type to
`TOPIC_TYPES` under the topic its producer writes to (an event alerts only when it arrives on
that topic, so a publisher on another topic cannot forge it), a test in `tests/test_rules.py`,
and, for a new topic, the topic to `TOPICS` plus a READ ACL for the `event-notifier` Kafka user.
