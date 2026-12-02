"""HMAC-SHA256 webhook signature computation and constant-time verification."""

import hashlib
import hmac


def compute_webhook_signature(secret: str, raw_body: bytes) -> str:
    """Compute a hex-encoded HMAC-SHA256 signature over raw request bytes."""
    return hmac.new(
        secret.encode("utf-8"),
        raw_body,
        hashlib.sha256,
    ).hexdigest()


def verify_webhook_signature(
    secret: str,
    raw_body: bytes,
    signature_header: str | None,
) -> bool:
    """Validate X-Imperion-Signature in constant time without logging secrets.

    Accepts either raw hex (`<hex>`) or prefixed (`sha256=<hex>`) formats.
    """
    if not signature_header:
        return False

    provided = signature_header.strip()
    if provided.lower().startswith("sha256="):
        provided = provided[7:].strip()

    if len(provided) != 64:
        return False

    expected = compute_webhook_signature(secret, raw_body)
    return hmac.compare_digest(expected, provided.lower())
