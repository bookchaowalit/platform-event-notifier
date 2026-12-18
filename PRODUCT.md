# Event Notifier

`bookchaowalit` owns Event Notifier. The platform owner and operators use its Telegram alerts to see
payments arrive, investigate failed or rejected data intakes, and review credit top-up exceptions.
The worker brings these events to one configured Telegram chat so operators can act without polling
each source system.

## Alert contract

The `event-notifier` consumer group reads `commerce.events.v1` and `data.ingest.v1` on Aiven Kafka.

| Event | Telegram message |
| --- | --- |
| `payment.intent.succeeded` | Formatted amount and currency, provider, and payment intent ID |
| `intake.intake.*` with status `failed` or `rejected` | Intake key, domain and dataset, attempt count, and error code when present |
| `credits.topup.mismatch` | Reason, expected and observed amounts when present, and shortened top-up and payment intent IDs |
| `credits.topup.refunded` | Refunded amount and total, shortened top-up and account IDs, and a prompt to review whether credits need manual reversal |

Rules send one plain-text message per matching event and commit unhandled events without sending.
An invalid JSON body, a non-object body, or a matching event that fails to render is counted as
invalid and committed so processing can continue. [Event rules](src/event_notifier/rules.py)

## Delivery and operations

- The worker synchronously commits the next Kafka offset after Telegram accepts a matching message.
  A send failure stops the run before the commit so the next run can retry the event. A message may
  appear twice if delivery succeeds but the worker stops before Kafka records the commit. Delivery is
  at least once while the event remains available at a valid Kafka offset.
- Before the first run, an operator uses `event-notifier init-group` to record the current topic ends
  as the starting offsets. The command leaves a fully initialised group alone and fails if it finds
  a mixture of committed and missing offsets. Operators review that condition before advancing any
  offsets. The normal consumer uses Kafka's `latest` reset policy when a partition has no usable
  checkpoint, including new partitions and offsets outside retention.
- `platform-jobs-worker` dispatches the production GitHub Actions workflow hourly at `:58` UTC. The
  default drain stops after five seconds of idle polls or a 240-second processing budget. A run fails
  if it cannot join the group within 30 seconds. Relay delays, backlog and retries can carry delivery
  into later runs. The uptime Worker monitors the `event-notifier` heartbeat with a three-hour window.
- When the `SENTRY_DSN` repository secret is set, every error that ends a run is also reported to the
  private Sentry project `platform-event-notifier` (errors only, no tracing). An empty secret turns it off.

## Data and access boundaries

- The dedicated Kafka SASL account has read access to the two subscribed topics. GitHub Actions
  receives Kafka and Telegram configuration through `NOTIFIER_*` repository secrets managed from
  Infisical. The heartbeat step uses a separate repository secret.
- Sentry reports carry the error class, the scrubbed message and the stack trace only: no local
  variables, no HTTP breadcrumb data (the Telegram URL holds the bot token), no log records, and
  passwords, bearer tokens, bot tokens and JWTs are scrubbed from messages before sending.
- Telegram receives the selected fields shown above. Its chat membership defines who can read the
  alert details. The public workflow reports counts and safe status or error summaries. It keeps
  event bodies, broker details and stderr out of the public log.
- Operators investigate or reverse transactions in the owning systems. Event Notifier delivers the
  alerts and records Kafka offsets.

[SPEC-001](specs/001-event-notifier/spec.md) covers the original payment and intake rules and runtime
guarantees. [README](README.md) covers the CLI. [Notify workflow](.github/workflows/notify.yml) shows
the dispatch and heartbeat steps.
