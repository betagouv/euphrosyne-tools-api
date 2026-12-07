"""Shared Sentry configuration for the API and the maintenance scripts."""

import logging
import os
import re
from typing import Any

import sentry_sdk
from sentry_sdk.integrations.logging import LoggingIntegration

FILTERED = "[Filtered]"

# Azure SAS tokens carry their signature in the `sig` query parameter. Sentry's
# built-in denylist only matches keys, so a SAS URL held in a variable named
# `url` or embedded in a message would be sent as is.
_SAS_SIGNATURE_RE = re.compile(r"(?i)\b(sig=)[^&\s\"'#]+")

# Extra terms on top of Sentry's built-in denylist (auth, token, key, ...).
# Matching is partial and case-insensitive on keys.
_SAS_TERMS = ["sas", "sig"]
# Client IP addresses forwarded by the reverse proxy (Azure App Service).
_CLIENT_IP_HEADER_TERMS = ["forwarded", "real-ip", "client-ip"]

DATA_COLLECTION: dict[str, Any] = {
    # No user identity nor client IP address.
    "user_info": False,
    # No incoming or outgoing HTTP bodies (e.g. Guacamole auth payload).
    "http_bodies": [],
    "http_headers": {
        "request": {"mode": "denylist", "terms": _CLIENT_IP_HEADER_TERMS},
    },
    "url_query_params": {"mode": "denylist", "terms": _SAS_TERMS},
    # The denylist only filters variables by name: ASGI `scope`, `request` or
    # `conn` variables would still carry the raw Authorization header and the
    # client IP address, and a `url` variable a SAS signature.
    "stack_frame_variables": False,
}


def scrub_sas_signatures(value: Any) -> Any:
    """Replace the value of every `sig=` parameter found in nested data."""
    if isinstance(value, str):
        return _SAS_SIGNATURE_RE.sub(rf"\1{FILTERED}", value)
    if isinstance(value, dict):
        return {key: scrub_sas_signatures(item) for key, item in value.items()}
    if isinstance(value, list):
        return [scrub_sas_signatures(item) for item in value]
    if isinstance(value, tuple):
        return tuple(scrub_sas_signatures(item) for item in value)
    return value


def _before_send(event, _hint):
    return scrub_sas_signatures(event)


def _before_breadcrumb(crumb, _hint):
    return scrub_sas_signatures(crumb)


def _before_send_span(span, _hint):
    return scrub_sas_signatures(span)


def init_sentry(**overrides: Any) -> None:
    options: dict[str, Any] = {
        "dsn": os.getenv("SENTRY_DSN"),
        # No tracing: sentry-sdk 3 only sends spans in the span v2 format, which
        # self-hosted Sentry supports from 26.4.2 (sentry.incubateur.net: 25.9.0).
        "traces_sample_rate": None,
        "environment": os.getenv("EUPHROSYNE_TOOLS_ENVIRONMENT", "dev"),
        "integrations": [
            # Since sentry-sdk 3, the logging integration is no longer enabled
            # by default and no longer turns errors into events. Alerts
            # (e.g. scripts/check_health.py) rely on logger.error events.
            # level=None: do not send every log record to Sentry Logs.
            LoggingIntegration(level=None, event_level=logging.ERROR),
        ],
        "data_collection": DATA_COLLECTION,
        "before_send": _before_send,
        "before_breadcrumb": _before_breadcrumb,
        "before_send_span": _before_send_span,
    }
    options.update(overrides)
    sentry_sdk.init(**options)
