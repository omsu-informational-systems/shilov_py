import json
import uuid
from pathlib import Path
from typing import Any

import pytest

from src.config import AppConfig
from src.modules.strategy.application.receive_candle import ReceiveCandleUseCase
from src.modules.strategy.core.entities import MessageEnvelope
from src.modules.strategy.core.validators import (
    validate_candle_payload,
    validate_envelope_structure,
)
from src.modules.strategy.ports.interfaces import MessagePublisherPort

FIXTURES_DIR = Path(__file__).parent / "fixtures"


class FakePublisher(MessagePublisherPort):
    def __init__(self) -> None:
        self.messages: list[tuple[str, str, MessageEnvelope]] = []

    def publish(self, topic: str, key: str, envelope: MessageEnvelope) -> None:
        self.messages.append((topic, key, envelope))


class FailingPublisher(MessagePublisherPort):
    def publish(self, topic: str, key: str, envelope: MessageEnvelope) -> None:
        raise RuntimeError("Не удалось опубликовать рекомендацию")


@pytest.fixture
def config() -> AppConfig:
    return AppConfig(
        bootstrap_servers="localhost:9092",
        kafka_username="test-user",
        kafka_password="test-password",
        kafka_ca_location=None,
        secret_key="test-secret-key",
        account_id="account-1",
        account_name="Тестовый аккаунт",
        group_id="group-1",
        strategy_id="strategy-1",
        service_name="service-1",
        app_version="1.0.0",
        kafka_group_id="service-1-v1",
        candle_topic="market.candle.closed",
        reg_request_topic="account.registration.request",
        reg_result_topic="account.registration.result",
        heartbeat_topic="account.service.heartbeat",
        rec_created_topic="strategy.recommendation.created",
        rec_result_topic="strategy.recommendation.result",
    )


@pytest.fixture
def candle_event() -> dict[str, Any]:
    with (FIXTURES_DIR / "candle_closed.json").open(encoding="utf-8") as fixture:
        return json.load(fixture)


def test_candle_is_converted_to_linked_hold_recommendation(
    config: AppConfig, candle_event: dict[str, Any]
) -> None:
    validate_envelope_structure(candle_event)
    candle = validate_candle_payload(candle_event["payload"])

    publisher = FakePublisher()
    use_case = ReceiveCandleUseCase(publisher=publisher, config=config)

    use_case.handle_candle(
        event_id=candle_event["eventId"],
        correlation_id=candle_event["correlationId"],
        candle=candle,
    )

    assert len(publisher.messages) == 1
    topic, key, envelope = publisher.messages[0]

    assert topic == config.rec_created_topic
    assert key == candle_event["eventId"]
    assert envelope.eventType == "strategy.recommendation.created"
    assert envelope.schemaVersion == "1.0"
    assert envelope.correlationId == candle_event["correlationId"]
    assert envelope.causationId == candle_event["eventId"]
    assert envelope.producer == config.service_name
    assert envelope.eventId != candle_event["eventId"]

    payload = envelope.payload
    uuid.UUID(payload["recommendationId"])
    assert payload["sourceEventId"] == candle_event["eventId"]
    assert payload["runId"] == candle_event["payload"]["runId"]
    assert payload["secretKey"] == config.secret_key
    assert payload["strategyId"] == config.strategy_id
    assert payload["accountId"] == config.account_id
    assert payload["groupId"] == config.group_id
    assert payload["instrument"] == candle_event["payload"]["instrument"]["ticker"]
    assert payload["sequenceNumber"] == candle_event["payload"]["sequenceNumber"]
    assert payload["signal"] == "HOLD"
    assert payload["confidence"] == 0.0
    assert payload["suggestedQuantity"] == 0
    assert payload["dataQuality"] == "OK"
    assert payload["reason"] == "Учебная заглушка HOLD"
    assert isinstance(payload["processingTimeMs"], int)
    assert payload["processingTimeMs"] >= 0
    assert payload["metadata"] == {}

    assert use_case.processed_candles == 1
    assert use_case.published_recommendations == 1
    assert use_case.last_sequence_number == candle_event["payload"]["sequenceNumber"]


def test_publish_failure_propagates_and_does_not_advance_counters(
    config: AppConfig, candle_event: dict[str, Any]
) -> None:
    candle = validate_candle_payload(candle_event["payload"])
    use_case = ReceiveCandleUseCase(publisher=FailingPublisher(), config=config)

    with pytest.raises(RuntimeError, match="Не удалось опубликовать рекомендацию"):
        use_case.handle_candle(
            event_id=candle_event["eventId"],
            correlation_id=candle_event["correlationId"],
            candle=candle,
        )

    assert use_case.processed_candles == 0
    assert use_case.published_recommendations == 0
    assert use_case.last_sequence_number is None
