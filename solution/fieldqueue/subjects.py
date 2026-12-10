"""Identity model and NATS subject/header encoding.

An acceptance is uniquely identified by the pair ``(source, accept_id)`` where
``source`` is the collection source (e.g. ``site-a``) and ``accept_id`` is the
caller-generated acceptance identifier (受理标识).  The same ``accept_id`` may
therefore be reused by different sources -- the pair is the dedup key, never the
bare id.

Each acceptance gets its own *keyed subject* inside the gateway-dedicated subject
range (default ``field.gateway.>``)::

    <prefix>.<token(source)>.<token(accept_id)>

Because the subject is unique per acceptance, the sender can recover an
already-stored message with a single ``get_last_msg`` lookup even after the
server's ``Nats-Msg-Id`` dedup window has elapsed.
"""

from __future__ import annotations

import base64
import hashlib
import json

# A base64url token longer than this is replaced by a short hex hash so that the
# resulting NATS subject stays well within practical subject-length limits.
_TOKEN_LIMIT = 120


def key_id(source: str, accept_id: str) -> str:
    """Stable 64-hex internal key for a ``(source, accept_id)`` pair."""
    canon = json.dumps(
        [str(source), str(accept_id)], ensure_ascii=False, separators=(",", ":")
    ).encode("utf-8")
    return hashlib.sha256(canon).hexdigest()


def encode_token(value: str) -> str:
    """Encode an arbitrary string into a token-safe ASCII string.

    Uses unpadded base64url (alphabet ``[A-Za-z0-9_-]``, all legal NATS subject
    token characters).  Over-long inputs collapse to ``h`` + sha256 hex.
    """
    raw = str(value).encode("utf-8")
    tok = base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=")
    if len(tok) <= _TOKEN_LIMIT:
        return tok
    return "h" + hashlib.sha256(raw).hexdigest()[:63]


def decode_token(token: str) -> str:
    """Inverse of :func:`encode_token` (hash-collapsed tokens are not reversible;
    those only appear in subjects, while headers carry the same encoding and the
    local store keeps the originals)."""
    if token.startswith("h") and len(token) == 64:
        # Collapsed form: cannot reverse; return the token itself.  The oracle
        # prefers the X-FQ-Source/X-FQ-Aid headers which use the same encoding
        # for ordinary-length values.
        return token
    pad = "=" * (-len(token) % 4)
    try:
        return base64.urlsafe_b64decode(token + pad).decode("utf-8")
    except Exception:
        return token


def subject_for(prefix: str, source: str, accept_id: str) -> str:
    """Return the keyed JetStream subject for one acceptance."""
    p = str(prefix).rstrip(".")
    return f"{p}.{encode_token(source)}.{encode_token(accept_id)}"


def msg_id_for(key: str) -> str:
    """Stable ``Nats-Msg-Id`` value for an acceptance (server-side dedup fast
    path inside the configured duplicate window)."""
    return f"fq-{key}"


# Header names carried on every published message so that the stream itself can
# be cross-checked by (source, accept_id) and the original body hash.
HDR_MSG_ID = "Nats-Msg-Id"
HDR_KEY = "X-FQ-Key"
HDR_SOURCE = "X-FQ-Source"
HDR_ACCEPT_ID = "X-FQ-AcceptId"
HDR_BODY_SHA256 = "X-FQ-Body-Sha256"
HDR_ORDER = "X-FQ-Order"
