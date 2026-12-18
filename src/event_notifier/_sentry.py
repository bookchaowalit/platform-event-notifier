"""Error reporting to Sentry (same rules as platform-cellkit ``cellkit/_sentry.py``).

A no-op unless SENTRY_DSN is set, so tests and local runs never send anything, and sentry-sdk is
imported only then. ``consumer.main`` calls ``init_sentry`` first and ``capture`` for every error
that ends a run, so the report is flushed before the process exits.

Nothing sensitive leaves the process: errors only (no tracing), no stack-frame local variables
(they hold the Kafka password, the Telegram bot token and event payloads), no HTTP breadcrumb data
(the Telegram URL holds the token), no log records, and every message is scrubbed of URL
passwords, bearer tokens, Telegram bot tokens and JWTs before it is sent. Messages go to stderr,
never stdout: stdout is the run's public JSON result.

Reporting never changes a run: a bad SENTRY_DSN or a failing SDK turns it off with one stderr
line, and capture() swallows its own errors, so exit codes and the JSON result stay the same.
"""

from __future__ import annotations

import os
import re
import sys
from typing import TYPE_CHECKING, Any, cast

if TYPE_CHECKING:
    from sentry_sdk.types import Event, Hint

SERVICE = "platform-event-notifier"

# scheme://user:password@host -> scheme://user:***@host
_URL_PASSWORD = re.compile(r"(?P<head>[a-zA-Z][a-zA-Z0-9+.-]*://[^\s:/@]+:)[^\s@]+(?=@)")
# key=value / key: value secrets in conninfo strings and similar
_KV_SECRET = re.compile(r"(?i)\b(password|passwd|pwd|secret|token|api[_-]?key)(\s*[=:]\s*)\S+")
_BEARER = re.compile(r"(?i)\bbearer\s+[A-Za-z0-9._~+/=-]+")
_JWT = re.compile(r"\beyJ[A-Za-z0-9_-]{5,}\.[A-Za-z0-9_-]{5,}\.[A-Za-z0-9_-]*")
# Telegram bot token, e.g. in https://api.telegram.org/bot<id>:<secret>/sendMessage
_BOT_TOKEN = re.compile(r"\d{5,}:[A-Za-z0-9_-]{20,}")


def scrub(text: str) -> str:
    text = _URL_PASSWORD.sub(r"\g<head>***", text)
    text = _KV_SECRET.sub(r"\1\2***", text)
    text = _BEARER.sub("Bearer ***", text)
    text = _BOT_TOKEN.sub("***bot-token***", text)
    return _JWT.sub("***jwt***", text)


def _scrub_event(event: Event, _hint: Hint) -> Event:
    # Scrubbed in place as a plain dict: the Event TypedDict is too strict for these edits.
    data = cast("dict[str, Any]", event)
    for exc in (data.get("exception") or {}).get("values") or []:
        if isinstance(exc.get("value"), str):
            exc["value"] = scrub(exc["value"])
    if isinstance(data.get("message"), str):
        data["message"] = scrub(data["message"])
    logentry = data.get("logentry")
    if isinstance(logentry, dict):
        # Keep only the scrubbed formatted text: a raw param (a token) is no longer next to its
        # label.
        formatted = logentry.get("formatted") or logentry.get("message")
        data["logentry"] = {"message": scrub(str(formatted))} if formatted else {}
    request = data.get("request")
    if isinstance(request, dict):
        data["request"] = {"method": request["method"]} if "method" in request else {}
    for crumb in (data.get("breadcrumbs") or {}).get("values") or []:
        if isinstance(crumb.get("message"), str):
            crumb["message"] = scrub(crumb["message"])
        crumb.pop("data", None)
    data.pop("extra", None)  # holds sys.argv
    trace = (data.get("contexts") or {}).get("trace")
    if isinstance(trace, dict):
        trace.pop("dynamic_sampling_context", None)
    return event


def _enabled() -> bool:
    return bool(os.environ.get("SENTRY_DSN", "").strip())


def init_sentry() -> None:
    if not _enabled():
        return
    try:
        _init(os.environ["SENTRY_DSN"].strip())
    except Exception as exc:  # noqa: BLE001 - a bad DSN or SDK must never change the run
        print(f"sentry: disabled ({type(exc).__name__})", file=sys.stderr, flush=True)


def _init(dsn: str) -> None:
    import sentry_sdk
    from sentry_sdk.integrations.logging import LoggingIntegration

    sentry_sdk.init(
        dsn=dsn,
        environment=os.environ.get("SENTRY_ENVIRONMENT", "production"),
        release=os.environ.get("SENTRY_RELEASE") or os.environ.get("GITHUB_SHA") or None,
        # None (not 0.0) disables tracing completely.
        traces_sample_rate=None,
        send_default_pii=False,
        include_local_variables=False,  # frame locals hold broker and bot credentials
        max_request_body_size="never",
        before_send=_scrub_event,
        # Log records are neither events nor breadcrumbs: free-form log text can carry secrets
        # that no pattern can recognise. capture() and unhandled exceptions still report.
        integrations=[LoggingIntegration(level=None, event_level=None, sentry_logs_level=None)],
    )
    sentry_sdk.set_tag("service", SERVICE)
    print(f"sentry: enabled for {SERVICE}", file=sys.stderr, flush=True)


def capture(exc: BaseException) -> None:
    """Report an exception that ends a run and flush it before the process exits."""
    if not _enabled():
        return
    try:
        import sentry_sdk

        sentry_sdk.capture_exception(exc)
        sentry_sdk.flush(5)
    except Exception:  # noqa: BLE001, S110 - reporting must never change the run's outcome
        pass
