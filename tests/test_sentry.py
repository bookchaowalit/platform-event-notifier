import json
import sys

import pytest
import sentry_sdk

from event_notifier import _sentry
from event_notifier import consumer as mod

DSN = "https://public@o0.ingest.sentry.io/0"


@pytest.fixture
def fake_sdk(monkeypatch):
    """Record what would reach Sentry without sending anything."""
    calls = {"init": [], "tags": {}, "captured": [], "flushed": 0}

    def flush(timeout=None):
        calls["flushed"] += 1

    monkeypatch.setattr(sentry_sdk, "init", lambda **kw: calls["init"].append(kw))
    monkeypatch.setattr(sentry_sdk, "set_tag", lambda k, v: calls["tags"].__setitem__(k, v))
    monkeypatch.setattr(sentry_sdk, "capture_exception", lambda e: calls["captured"].append(e))
    monkeypatch.setattr(sentry_sdk, "flush", flush)
    return calls


def test_no_dsn_is_a_noop(monkeypatch):
    monkeypatch.delenv("SENTRY_DSN", raising=False)
    calls = []
    monkeypatch.setitem(
        sys.modules, "sentry_sdk", type("Fake", (), {"init": lambda **kw: calls.append(kw)})
    )
    _sentry.init_sentry()
    _sentry.capture(RuntimeError("x"))  # must not import or call sentry_sdk
    assert calls == []


def test_dsn_initialises_errors_only_without_pii(monkeypatch, capsys, fake_sdk):
    monkeypatch.setenv("SENTRY_DSN", DSN)
    monkeypatch.delenv("SENTRY_ENVIRONMENT", raising=False)
    monkeypatch.delenv("SENTRY_RELEASE", raising=False)
    monkeypatch.setenv("GITHUB_SHA", "abc123")
    _sentry.init_sentry()
    (kw,) = fake_sdk["init"]
    assert kw["dsn"] == DSN
    assert kw["environment"] == "production"
    assert kw["release"] == "abc123"
    assert kw["traces_sample_rate"] is None
    assert kw["send_default_pii"] is False
    assert kw["include_local_variables"] is False
    assert kw["max_request_body_size"] == "never"
    assert kw["before_send"] is _sentry._scrub_event
    (logging_integration,) = kw["integrations"]
    assert logging_integration._handler is None
    assert logging_integration._breadcrumb_handler is None
    assert logging_integration._sentry_logs_handler is None
    assert fake_sdk["tags"] == {"service": "platform-event-notifier"}
    captured = capsys.readouterr()
    assert "sentry: enabled for platform-event-notifier" in captured.err
    assert captured.out == ""  # stdout is the run's JSON result


def test_capture_sends_and_flushes(monkeypatch, fake_sdk):
    monkeypatch.setenv("SENTRY_DSN", DSN)
    exc = RuntimeError("boom")
    _sentry.capture(exc)
    assert fake_sdk["captured"] == [exc]
    assert fake_sdk["flushed"] == 1


def test_main_captures_and_flushes_an_unexpected_error(monkeypatch, fake_sdk):
    monkeypatch.setenv("SENTRY_DSN", DSN)

    def boom(environ=None):
        raise RuntimeError("unexpected")

    monkeypatch.setattr(mod, "kafka_config_from_env", boom)
    with pytest.raises(RuntimeError, match="unexpected"):
        mod.main(["run"])
    assert len(fake_sdk["init"]) == 1
    assert [str(e) for e in fake_sdk["captured"]] == ["unexpected"]
    assert fake_sdk["flushed"] == 1


def test_main_captures_a_handled_config_error(monkeypatch, capsys, fake_sdk):
    monkeypatch.setenv("SENTRY_DSN", DSN)
    monkeypatch.delenv("NOTIFIER_KAFKA_BOOTSTRAP", raising=False)
    assert mod.main(["run"]) == 2
    assert '"missing NOTIFIER_KAFKA_BOOTSTRAP"' in capsys.readouterr().out
    assert [type(e) for e in fake_sdk["captured"]] == [KeyError]
    assert fake_sdk["flushed"] == 1


def test_main_without_dsn_reports_nothing(monkeypatch, fake_sdk):
    monkeypatch.delenv("SENTRY_DSN", raising=False)
    monkeypatch.delenv("NOTIFIER_KAFKA_BOOTSTRAP", raising=False)
    assert mod.main(["run"]) == 2
    assert fake_sdk == {"init": [], "tags": {}, "captured": [], "flushed": 0}


def test_run_error_is_captured(monkeypatch, fake_sdk):
    monkeypatch.setenv("SENTRY_DSN", DSN)

    class Unjoined:
        def poll(self, timeout):
            return None

        def assigned(self):
            return False

        def commit(self, message):
            raise AssertionError

        def close(self):
            pass

    result = mod.run(Unjoined(), send=lambda text: None, join_timeout=0.0)
    assert result.status == "error"
    assert [str(e) for e in fake_sdk["captured"]] == ["consumer group not joined"]


# Fixture secrets are assembled at runtime so secret scanners don't flag the test file.
_PW = "s3cr" + "%40t"
_JWT = ".".join(["eyJ" + "hbGciOiJub25lIn0", "eyJ" + "zdWIiOiJ0ZXN0In0", "c2ln" + "bmF0dXJl"])
_BOT = "1234567" + "89:" + "AAHdqTcvCH1vGWJxfSeofSAs0K5PALDsaw"


def test_scrub_removes_url_passwords_tokens_and_jwts():
    text = (
        f"connect postgresql://u:{_PW}@db.example/x failed; "
        "pass"
        + "word="
        + "dummy-value Authorization: Bearer "
        + "abc.def-ghi "
        + _JWT
        + f" https://api.telegram.org/bot{_BOT}/sendMessage"
    )
    out = _sentry.scrub(text)
    for secret in (_PW, "dummy-value", "abc.def-ghi", _JWT, _BOT):
        assert secret not in out
    assert "postgresql://u:***@db.example/x" in out


def test_scrub_event_drops_request_details_breadcrumb_data_and_extra():
    event = {
        "exception": {"values": [{"value": "bad url postgres://u:" + "pw" + "@h/db"}]},
        "message": "bot " + _BOT,
        "request": {"method": "POST", "url": "https://x", "data": {"a": 1}},
        "breadcrumbs": {
            "values": [
                {"message": "GET with Bearer abc", "data": {"url": f"https://t/bot{_BOT}/x"}},
            ]
        },
        "extra": {"sys.argv": ["run"]},
        "contexts": {"trace": {"trace_id": "t", "dynamic_sampling_context": {"u": "alice"}}},
    }
    out = _sentry._scrub_event(event, {})
    assert out["exception"]["values"][0]["value"] == "bad url postgres://u:***@h/db"
    assert _BOT not in out["message"]
    assert out["request"] == {"method": "POST"}
    assert "data" not in out["breadcrumbs"]["values"][0]
    assert "abc" not in out["breadcrumbs"]["values"][0]["message"]
    assert "extra" not in out
    assert out["contexts"]["trace"] == {"trace_id": "t"}
    assert _BOT not in str(out)


def test_scrub_event_log_entries():
    token = "opaque" + "-token-value"
    event = {
        "logentry": {
            "message": "Authorization: Bearer %s",
            "params": [token],
            "formatted": "Authorization: Bearer " + token,
        },
        "request": {"url": "https://x"},
    }
    out = _sentry._scrub_event(event, {})
    assert out["logentry"] == {"message": "Authorization: Bearer ***"}
    assert out["request"] == {}
    assert token not in str(out)
    assert _sentry._scrub_event({"logentry": {}}, {})["logentry"] == {}


def test_malformed_dsn_is_disabled_not_fatal(monkeypatch, capsys):
    monkeypatch.setenv("SENTRY_DSN", "not-a-dsn")
    _sentry.init_sentry()  # must not raise
    err = capsys.readouterr().err
    assert "sentry: disabled (" in err
    assert "not-a-dsn" not in err


def test_main_with_malformed_dsn_keeps_exit_code_and_json(monkeypatch, capsys):
    monkeypatch.delenv("NOTIFIER_KAFKA_BOOTSTRAP", raising=False)
    monkeypatch.delenv("SENTRY_DSN", raising=False)
    assert mod.main(["run"]) == 2
    baseline = capsys.readouterr().out
    monkeypatch.setenv("SENTRY_DSN", "not-a-dsn")
    assert mod.main(["run"]) == 2
    captured = capsys.readouterr()
    assert captured.out == baseline
    assert json.loads(captured.out) == {
        "status": "error",
        "error": "missing NOTIFIER_KAFKA_BOOTSTRAP",
    }
    assert "sentry: disabled (" in captured.err


def test_main_with_malformed_dsn_runs_a_successful_job(monkeypatch, capsys):
    monkeypatch.setenv("SENTRY_DSN", "not-a-dsn")
    monkeypatch.setattr(mod, "kafka_config_from_env", lambda environ=None: {})
    monkeypatch.setattr(mod, "telegram_sender", lambda token, chat: lambda text: None)
    monkeypatch.setenv("NOTIFIER_TELEGRAM_BOT_TOKEN", "t")
    monkeypatch.setenv("NOTIFIER_TELEGRAM_CHAT_ID", "c")
    monkeypatch.delenv("NOTIFIER_DELIVERY_MODE", raising=False)

    class Idle:
        def __init__(self, config):
            pass

        def poll(self, timeout):
            return None

        def assigned(self):
            return True

        def commit(self, message):
            raise AssertionError

        def close(self):
            pass

    monkeypatch.setattr(mod, "KafkaConsumer", Idle)
    assert mod.main(["run", "--run-seconds", "0"]) == 0
    assert json.loads(capsys.readouterr().out)["status"] == "ok"


def test_capture_failure_does_not_change_the_run(monkeypatch, fake_sdk):
    monkeypatch.setenv("SENTRY_DSN", DSN)

    def broken(e):
        raise RuntimeError("transport down")

    monkeypatch.setattr(sentry_sdk, "capture_exception", broken)
    _sentry.capture(ValueError("x"))  # must not raise
