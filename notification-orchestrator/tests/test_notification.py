import pytest
import asyncio
from fastapi.testclient import TestClient
from unittest.mock import AsyncMock, patch, MagicMock
import json

# Import the FastAPI app
from app.main import app
from app.config import settings

client = TestClient(app)

# Sample payload that matches fallback model structure
sample_payload = {
    "event_code": "otp",
    "language": "en",
    "channels": {
        "sms": {
            "recipient": "+911234567890",
            "template_name": "otp_sms",
            "variables": {"code": "1234"},
            "metadata": {}
        },
        "email": {
            "recipient": "user@example.com",
            "template_name": "otp_email",
            "variables": {"code": "1234"},
            "metadata": {}
        }
    }
}

@pytest.fixture(autouse=True)
def noop_kafka_start_stop(monkeypatch):
    # Patch kafka_producer.publish to avoid real Kafka
    import app.main as mainmod
    async def fake_publish(topic, key, payload):
        # just record
        return None
    monkeypatch.setattr(mainmod.kafka_producer, "publish", AsyncMock(side_effect=fake_publish))
    yield

@pytest.mark.asyncio
async def test_post_notification_success(monkeypatch):
    # Patch render_template to return simple template result
    from app.models import TemplateResponse
    async def fake_render(template_name, variables, language):
        return TemplateResponse(subject="subj", body=f"body for {template_name}")
    monkeypatch.setattr("app.template_client.render_template", AsyncMock(side_effect=fake_render))

    headers = {
        "event-code": "otp",
        "x-notification-correlation-id": "test-1234",
        "channel": "sms,email",
        "accept-language": "en"
    }
    resp = client.post("/api/v2/notification", json=sample_payload, headers=headers)
    assert resp.status_code == 200
    data = resp.json()
    assert data["correlation_id"] == "test-1234"
    statuses = {s["channel"]: s for s in data["statuses"]}
    assert statuses["sms"]["enqueued"] is True
    assert statuses["email"]["enqueued"] is True

def test_idempotency(monkeypatch):
    # simulate duplicate: first request ok, second should 409
    from app.models import TemplateResponse
    async def fake_render(template_name, variables, language):
        return TemplateResponse(subject="subj", body=f"body for {template_name}")
    monkeypatch.setattr("app.template_client.render_template", AsyncMock(side_effect=fake_render))

    headers = {
        "event-code": "otp",
        "x-notification-correlation-id": "duplicate-1",
        "channel": "sms",
        "accept-language": "en"
    }
    resp1 = client.post("/api/v2/notification", json=sample_payload, headers=headers)
    assert resp1.status_code == 200

    # second request with same id
    resp2 = client.post("/api/v2/notification", json=sample_payload, headers=headers)
    assert resp2.status_code == 409
