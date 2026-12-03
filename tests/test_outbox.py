import base64
import io
import json
import subprocess
import urllib.error
import urllib.parse

import pytest

from event_notifier import delivery
from event_notifier.consumer import SendError


class HttpReply(io.BytesIO):
    def __init__(self, status, body=b""):
        super().__init__(body)
        self.status = status


RECEIPT_ID = "cbf72193-cf96-45ad-9081-1090f01d2783"


def test_outbox_queues_with_stable_key_and_only_the_rendered_message(monkeypatch):
    requests = []

    def accept(request, timeout):
        requests.append(request)
        status = "delivered" if len(requests) == 2 else "queued"
        return HttpReply(
            202,
            json.dumps({"id": RECEIPT_ID, "status": status, **json.loads(request.data)}).encode(),
        )

    monkeypatch.setattr(delivery._HTTP, "open", accept)
    send = delivery.outbox_sender("https://gateway.example.invalid", "-123", lambda: "fixture")
    event = ("event", "commerce.events.v1", "payment.intent.succeeded", "synthetic-id")
    send(event, "Rendered alert")
    send(event, "Rendered alert")
    send(
        ("event", "commerce.events.v1", "payment.intent.succeeded", "different-id"),
        "Rendered alert",
    )
    delivery.outbox_sender("https://gateway.example.invalid", "-456", lambda: "fixture")(
        event, "Rendered alert"
    )

    first = requests[0]
    assert first.full_url == "https://gateway.example.invalid/v1/platform-communication/v1/messages"
    assert first.get_method() == "POST"
    assert first.get_header("Authorization") == "Bearer fixture"
    assert json.loads(first.data) == {
        "channel": "telegram",
        "recipient": "-123",
        "body": "Rendered alert",
    }
    keys = [request.get_header("Idempotency-key") for request in requests]
    assert keys[0] == keys[1]
    assert len(set(keys)) == 3
    assert keys[0].startswith("event-notifier:v1:") and len(keys[0]) < 128
    assert "synthetic-id" not in keys[0]


@pytest.mark.parametrize("code", [200, 302, 409, 429, 503])
def test_outbox_requires_202_and_redacts_response_details(monkeypatch, code):
    def decline(request, timeout):
        if code == 200:
            return HttpReply(code, b"private fixture details")
        raise urllib.error.HTTPError(
            request.full_url, code, "private fixture details", {}, io.BytesIO(b"private response")
        )

    monkeypatch.setattr(delivery._HTTP, "open", decline)
    send = delivery.outbox_sender("https://gateway.example.invalid", "-123", lambda: "fixture")
    with pytest.raises(SendError) as error:
        send(("event", "commerce.events.v1", "payment.intent.succeeded", "synthetic-id"), "alert")
    assert str(error.value) == f"outbox rejected notification (HTTP {code})"


@pytest.mark.parametrize(
    "body",
    [
        b"",
        b"malformed private fixture details",
        b"[]",
        b'{"channel":"telegram","recipient":"-123","body":"alert"}',
        json.dumps(
            {"id": "bad-id", "channel": "telegram", "recipient": "-123", "body": "alert"}
        ).encode(),
        json.dumps(
            {
                "id": "00000000-0000-0000-0000-000000000000",
                "channel": "telegram",
                "recipient": "-123",
                "body": "alert",
            }
        ).encode(),
        json.dumps(
            {"id": RECEIPT_ID, "channel": "email", "recipient": "-123", "body": "alert"}
        ).encode(),
        json.dumps(
            {"id": RECEIPT_ID, "channel": "telegram", "recipient": "-456", "body": "alert"}
        ).encode(),
        json.dumps(
            {"id": RECEIPT_ID, "channel": "telegram", "recipient": "-123", "body": "other"}
        ).encode(),
        json.dumps(
            {
                "id": RECEIPT_ID,
                "channel": "telegram",
                "recipient": "-123",
                "body": "alert",
                "extra": " " * 65_536,
            }
        ).encode(),
    ],
    ids=[
        "empty",
        "malformed",
        "not-an-object",
        "missing-id",
        "invalid-id",
        "nil-id",
        "wrong-channel",
        "wrong-recipient",
        "wrong-body",
        "oversized",
    ],
)
def test_outbox_rejects_an_unconfirmed_202_without_logging_receipt(monkeypatch, body):
    monkeypatch.setattr(delivery._HTTP, "open", lambda request, timeout: HttpReply(202, body))
    send = delivery.outbox_sender("https://gateway.example.invalid", "-123", lambda: "fixture")
    with pytest.raises(SendError, match="^outbox receipt invalid$"):
        send(("event", "commerce.events.v1", "payment.intent.succeeded", "synthetic-id"), "alert")


@pytest.mark.parametrize("origin", ["http://example.invalid", "https://a@b", "https://a/path"])
def test_outbox_refuses_a_non_https_origin_without_calling_token_provider(origin):
    def broken_token():
        pytest.fail("invalid config must not acquire credentials")

    with pytest.raises(SendError, match="invalid gateway origin"):
        delivery.outbox_sender(origin, "-123", broken_token)


def _b64decode(part):
    return base64.urlsafe_b64decode(part + "=" * (-len(part) % 4))


def test_identity_token_is_scoped_and_signed_for_the_identity_endpoint(monkeypatch, tmp_path):
    private = subprocess.check_output(
        ["openssl", "genpkey", "-algorithm", "RSA", "-pkeyopt", "rsa_keygen_bits:2048"],
        stderr=subprocess.DEVNULL,
    )
    public = tmp_path / "public.pem"
    public.write_bytes(subprocess.check_output(["openssl", "pkey", "-pubout"], input=private))
    requests = []
    clock = iter([1, 2, 602])
    monkeypatch.setattr(delivery, "monotonic", lambda: next(clock))

    def exchange(request, timeout):
        requests.append(request)
        return HttpReply(
            200,
            json.dumps(
                {
                    "access_token": f"scoped-fixture-{len(requests)}",
                    "token_type": "Bearer",
                    "expires_in": 600,
                }
            ).encode(),
        )

    monkeypatch.setattr(delivery._HTTP, "open", exchange)
    token = delivery.identity_token("https://identity.example.invalid", private.decode())
    assert token() == token() == "scoped-fixture-1"
    assert len(requests) == 1
    assert token() == "scoped-fixture-2"
    request = requests[0]
    assert request.full_url == "https://identity.example.invalid/v1/token"
    fields = urllib.parse.parse_qs(request.data.decode())
    assert fields["audience"] == ["communication-api"]
    assert fields["scope"] == ["messages:write"]
    assert fields["grant_type"] == ["client_credentials"]
    assert fields["client_assertion_type"] == [
        "urn:ietf:params:oauth:client-assertion-type:jwt-bearer"
    ]
    header, payload, signature = fields["client_assertion"][0].split(".")
    assert json.loads(_b64decode(header))["alg"] == "RS256"
    claims = json.loads(_b64decode(payload))
    assert claims["aud"] == request.full_url
    assert claims["iss"] == claims["sub"] == "event-notifier"
    assert claims["jti"] and 0 < claims["exp"] - claims["iat"] <= 300
    renewed = urllib.parse.parse_qs(requests[1].data.decode())["client_assertion"][0]
    assert json.loads(_b64decode(renewed.split(".")[1]))["jti"] != claims["jti"]
    sig_path = tmp_path / "signature"
    sig_path.write_bytes(_b64decode(signature))
    subprocess.run(
        ["openssl", "dgst", "-sha256", "-verify", str(public), "-signature", str(sig_path)],
        input=f"{header}.{payload}".encode(),
        check=True,
        capture_output=True,
    )
