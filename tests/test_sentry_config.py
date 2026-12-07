import json
import logging
from unittest.mock import MagicMock, patch

import pytest
import sentry_sdk
from azure.core.exceptions import ClientAuthenticationError
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sentry_sdk.transport import Transport

from scripts import check_health
from sentry_config import FILTERED, init_sentry, scrub_sas_signatures

FAKE_DSN = "https://public@sentry.example.invalid/1"
SAS_SIGNATURE = "c2VjcmV0LXNpZ25hdHVyZQ%3D%3D"
SAS_URL = (
    "https://account.blob.core.windows.net/container/file.h5"
    f"?sv=2024-01-01&sp=r&sig={SAS_SIGNATURE}"
)
# Kept away from the frames' source context, which is sent with events.
SECRET_JWT = "Bearer secret-jwt"
SECRET_COOKIE = "session=secret-cookie"
SECRET_BODY = {"password": "secret-body"}
CLIENT_IP = "198.51.100.9"
FORWARDED_IP = "203.0.113.7"


class CapturingTransport(Transport):
    def __init__(self, options=None):
        super().__init__(options)
        self.envelopes = []

    def capture_envelope(self, envelope):
        self.envelopes.append(envelope)

    def items(self, item_type: str):
        return [
            item.payload.json
            for envelope in self.envelopes
            for item in envelope.items
            if item.type == item_type
        ]

    def events(self):
        return self.items("event")


@pytest.fixture(name="transport")
def fixture_transport():
    transport = CapturingTransport()
    init_sentry(dsn=FAKE_DSN, transport=transport)
    yield transport
    sentry_sdk.flush()
    init_sentry(dsn=None)


def _event_payload(transport: CapturingTransport) -> str:
    sentry_sdk.flush()
    events = transport.events()
    assert len(events) == 1
    return json.dumps(events[0])


def test_init_options_are_accepted(transport: CapturingTransport):
    options = sentry_sdk.get_client().options
    assert options["data_collection"]["user_info"] is False
    assert options["data_collection"]["http_bodies"] == []
    assert options["data_collection"]["stack_frame_variables"] is False
    assert sentry_sdk.get_client().get_integration("logging") is not None


def test_requests_send_no_span(transport: CapturingTransport):
    app = FastAPI()

    @app.get("/ok")
    async def ok():
        return {}

    client = TestClient(app)
    for _ in range(50):
        assert client.get("/ok").status_code == 200
    sentry_sdk.flush()
    assert not transport.items("span")


def test_logger_error_creates_event(transport: CapturingTransport):
    logging.getLogger("tests.sentry").error("Service(s) down: azure")
    sentry_sdk.flush()
    events = transport.events()
    assert len(events) == 1
    assert events[0]["logentry"]["message"] == "Service(s) down: azure"
    assert events[0]["level"] == "error"


def test_logger_info_is_neither_event_nor_sentry_log(
    transport: CapturingTransport,
):
    logger = logging.getLogger("tests.sentry")
    logger.setLevel(logging.INFO)
    logger.info("routine message")
    logger.warning("warning message")
    sentry_sdk.flush()
    assert not transport.events()
    assert not transport.items("log")


def test_check_health_failure_creates_event(transport: CapturingTransport):
    credential = MagicMock()
    credential.get_token.side_effect = ClientAuthenticationError("Azure is down")
    with (
        patch.object(check_health, "DefaultAzureCredential", return_value=credential),
        patch.dict("os.environ", {"GUACAMOLE_ENABLED": ""}),
        pytest.raises(check_health.HealthCheckException),
    ):
        check_health.check_health()

    payload = _event_payload(transport)
    assert "Azure is down" in payload


def test_route_exception_does_not_send_pii(transport: CapturingTransport):
    app = FastAPI()

    @app.post("/boom")
    async def boom():
        url = SAS_URL  # noqa: F841  # pylint: disable=unused-variable
        raise RuntimeError(f"cannot read {SAS_URL}")

    client = TestClient(app, raise_server_exceptions=False, client=(CLIENT_IP, 123))
    response = client.post(
        f"/boom?sig={SAS_SIGNATURE}&page=2",
        headers={
            "Authorization": SECRET_JWT,
            "Cookie": SECRET_COOKIE,
            "X-Forwarded-For": FORWARDED_IP,
            "X-Client-IP": FORWARDED_IP,
        },
        json=SECRET_BODY,
    )
    assert response.status_code == 500

    payload = _event_payload(transport)
    event = json.loads(payload)
    assert event["exception"]["values"][-1]["type"] == "RuntimeError"
    for secret in (
        "secret-jwt",
        "secret-cookie",
        "secret-body",
        CLIENT_IP,
        FORWARDED_IP,
        SAS_SIGNATURE,
    ):
        assert secret not in payload
    assert "REMOTE_ADDR" not in payload
    assert "user" not in event
    assert "data" not in event["request"]
    assert event["request"]["headers"]["authorization"] == FILTERED
    assert event["request"]["query_string"] == f"sig={FILTERED}&page=2"
    assert all("vars" not in frame for frame in _frames(event))


def _frames(event):
    return [
        frame
        for value in event["exception"]["values"]
        for frame in value["stacktrace"]["frames"]
    ]


def test_scrub_sas_signatures():
    assert scrub_sas_signatures({"a": [SAS_URL], "b": (1, "x&SIG=abc")}) == {
        "a": [SAS_URL.replace(SAS_SIGNATURE, FILTERED)],
        "b": (1, f"x&SIG={FILTERED}"),
    }
