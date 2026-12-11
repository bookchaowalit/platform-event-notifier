"""Submit a rendered notification through the scoped Communication API."""

from __future__ import annotations

import base64
import hashlib
import http.client
import json
import re
import subprocess
import time
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable
from tempfile import NamedTemporaryFile
from time import monotonic
from uuid import UUID, uuid4

EventIdentity = tuple[str | int, ...]
Enqueue = Callable[[EventIdentity, str], None]


class SendError(RuntimeError):
    """A notification was not acknowledged; the message is safe for public logs."""


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


_HTTP = urllib.request.build_opener(urllib.request.ProxyHandler({}), _NoRedirect())
# Communication caps the request at 32 KiB. Allow extra room for receipt metadata.
_OUTBOX_RECEIPT_MAX_BYTES = 64 * 1024


def _https_endpoint(origin: str, path: str, service: str) -> str:
    try:
        url = urllib.parse.urlsplit(origin)
        if (
            url.scheme == "https"
            and url.hostname
            and url.username is None
            and url.password is None
            and url.path in ("", "/")
            and not url.query
            and not url.fragment
            and (url.port is None or 0 < url.port < 65536)
            and not any(ch.isspace() or ch == "\\" for ch in origin)
        ):
            return f"https://{url.netloc}{path}"
    except ValueError:
        pass
    raise SendError(f"invalid {service} origin")


def _matches_outbox_receipt(payload: bytes, recipient: str, text: str) -> bool:
    if len(payload) > _OUTBOX_RECEIPT_MAX_BYTES:
        return False
    try:
        receipt = json.loads(payload)
        if not isinstance(receipt, dict) or not isinstance(receipt.get("id"), str):
            return False
        return (
            UUID(receipt["id"]).int != 0
            and receipt.get("channel") == "telegram"
            and receipt.get("recipient") == recipient
            and receipt.get("body") == text
        )
    except (ValueError, RecursionError):
        return False


def outbox_sender(gateway_origin: str, recipient: str, token: Callable[[], str]) -> Enqueue:
    endpoint = _https_endpoint(gateway_origin, "/v1/platform-communication/v1/messages", "gateway")
    if not re.fullmatch(r"-?[0-9]{1,20}", recipient):
        raise SendError("invalid outbox recipient")

    def enqueue(identity: EventIdentity, text: str) -> None:
        # A duplicate from another Kafka offset must target the same row for this recipient.
        canonical = json.dumps([recipient, identity], separators=(",", ":")).encode()
        key = "event-notifier:v1:" + hashlib.sha256(canonical).hexdigest()
        request = urllib.request.Request(
            endpoint,
            data=json.dumps({"channel": "telegram", "recipient": recipient, "body": text}).encode(),
            headers={
                "Authorization": f"Bearer {token()}",
                "Content-Type": "application/json",
                "Idempotency-Key": key,
            },
        )
        try:
            with _HTTP.open(request, timeout=35) as response:
                status = response.status
                if status == 202:
                    payload = response.read(_OUTBOX_RECEIPT_MAX_BYTES + 1)
                    if not _matches_outbox_receipt(payload, recipient, text):
                        raise SendError("outbox receipt invalid")
                    return
        except urllib.error.HTTPError as exc:
            status = exc.code
            exc.close()
        except (OSError, http.client.HTTPException, ValueError):
            raise SendError("outbox request failed") from None
        raise SendError(f"outbox rejected notification (HTTP {status})")

    return enqueue


def _jwt_part(data: bytes) -> bytes:
    return base64.urlsafe_b64encode(data).rstrip(b"=")


def _assertion(endpoint: str, private_key: str) -> str:
    client = "event-notifier"
    now = int(time.time())
    claims = {
        "iss": client,
        "sub": client,
        "aud": endpoint,
        "iat": now,
        "exp": now + 120,
        "jti": str(uuid4()),
    }
    content = (
        _jwt_part(b'{"alg":"RS256","typ":"JWT"}') + b"." + _jwt_part(json.dumps(claims).encode())
    )
    try:
        with NamedTemporaryFile() as key_file:
            key_file.write(private_key.encode())
            key_file.flush()
            signature = subprocess.run(
                ["openssl", "dgst", "-sha256", "-sign", key_file.name],
                input=content,
                stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL,
                check=True,
                timeout=5,
            ).stdout
    except (OSError, subprocess.SubprocessError):
        raise SendError("identity assertion failed") from None
    return (content + b"." + _jwt_part(signature)).decode("ascii")


def identity_token(origin: str, private_key: str) -> Callable[[], str]:
    endpoint = _https_endpoint(origin, "/v1/token", "identity")
    if not private_key.strip():
        raise SendError("missing notifier identity private key")

    cached_token: str | None = None
    renew_at = 0.0

    def token() -> str:
        nonlocal cached_token, renew_at
        now = monotonic()
        if cached_token is not None and now < renew_at:
            return cached_token
        request = urllib.request.Request(
            endpoint,
            data=urllib.parse.urlencode(
                {
                    "grant_type": "client_credentials",
                    "client_assertion_type": "urn:ietf:params:oauth:client-assertion-type:jwt-bearer",
                    "client_assertion": _assertion(endpoint, private_key),
                    "audience": "communication-api",
                    "scope": "messages:write",
                }
            ).encode(),
            headers={"Content-Type": "application/x-www-form-urlencoded"},
        )
        try:
            with _HTTP.open(request, timeout=30) as response:
                if response.status != 200:
                    raise SendError("identity token request failed")
                payload = json.loads(response.read(65536))
        except urllib.error.HTTPError as exc:
            exc.close()
            raise SendError("identity token request failed") from None
        except (OSError, http.client.HTTPException, ValueError):
            raise SendError("identity token request failed") from None
        if not isinstance(payload, dict):
            raise SendError("identity returned an invalid token")
        access_token, ttl = payload.get("access_token"), payload.get("expires_in")
        if (
            not isinstance(access_token, str)
            or not re.fullmatch(r"[A-Za-z0-9._~-]+", access_token)
            or type(ttl) is not int
            or ttl <= 0
        ):
            raise SendError("identity returned an invalid token")
        cached_token, renew_at = access_token, now + max(0, ttl - 35)
        return access_token

    return token
