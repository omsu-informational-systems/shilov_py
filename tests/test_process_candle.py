import json
import uuid
from pathlib import Path
from typing import Any

import pytest

from src.modules.strategy.adapters.kafka.schemas import (
    parse_candle_event,
    validate_envelope_structure,
)
from src.modules.strategy.application.identity import ServiceIdentity
from src.modules.strategy.application.ports import (
    HeartbeatPublisherPort,
    RecommendationPublisherPort,
    RegistrationPublisherPort,
)
from src.modules.strategy.application.process_candle import ProcessCandleUseCase
from src.modules.strategy.application.register_service import RegisterServiceUseCase
from src.modules.strategy.application.send_heartbeat import SendHeartbeatUseCase
from src.modules.strategy.application.stats import ServiceStats
from src.modules.strategy.core.entities import (
    DataQuality,
    Heartbeat,
    Recommendation,
    RegistrationResult,
    RegistrationStatus,
    Signal,
)

FIXTURES_DIR = Path(__file__).parent / "fixtures"


class FakeRecommendationPublisher(RecommendationPublisherPort):
    def __init__(self) -> None:
        self.recommendations: list[Recommendation] = []

    def publish_recommendation(self, recommendation: Recommendation) -> str:
        self.recommendations.append(recommendation)
        return str(uuid.uuid4())


class FailingRecommendationPublisher(RecommendationPublisherPort):
    def publish_recommendation(self, recommendation: Recommendation) -> str:
        raise RuntimeError("Не удалось опубликовать рекомендацию")


class FakeHeartbeatPublisher(HeartbeatPublisherPort):
    def __init__(self) -> None:
        self.heartbeats: list[Heartbeat] = []

    def publish_heartbeat(self, heartbeat: Heartbeat) -> None:
        self.heartbeats.append(heartbeat)


class FakeRegistrationPublisher(RegistrationPublisherPort):
    def __init__(self) -> None:
        self.requests: list[ServiceIdentity] = []
        self.last_event_id = "reg-req-1"

    def publish_registration_request(self, identity: ServiceIdentity) -> str:
        self.requests.append(identity)
        return self.last_event_id


@pytest.fixture
def identity() -> ServiceIdentity:
    return ServiceIdentity(
        account_id="account-1",
        account_name="Тестовый аккаунт",
        group_id="group-1",
        strategy_id="strategy-1",
        service_name="service-1",
        app_version="1.0.0",
    )


@pytest.fixture
def candle_event() -> dict[str, Any]:
    with (FIXTURES_DIR / "candle_closed.json").open(encoding="utf-8") as fixture:
        return json.load(fixture)


def test_candle_is_converted_to_linked_hold_recommendation(
    identity: ServiceIdentity,
    candle_event: dict[str, Any],
) -> None:
    validate_envelope_structure(candle_event)
    candle = parse_candle_event(candle_event)

    publisher = FakeRecommendationPublisher()
    stats = ServiceStats(instance_id="instance-1", started_at="2026-10-14T07:55:00Z")
    use_case = ProcessCandleUseCase(
        publisher=publisher,
        identity=identity,
        stats=stats,
    )

    recommendation = use_case.handle_candle(candle)

    assert len(publisher.recommendations) == 1
    published = publisher.recommendations[0]
    assert published == recommendation

    uuid.UUID(published.recommendation_id)
    assert published.source_event_id == candle_event["eventId"]
    assert published.correlation_id == candle_event["correlationId"]
    assert published.run_id == candle_event["payload"]["runId"]
    assert published.strategy_id == identity.strategy_id
    assert published.account_id == identity.account_id
    assert published.group_id == identity.group_id
    assert published.instrument == candle_event["payload"]["instrument"]["ticker"]
    assert published.sequence_number == candle_event["payload"]["sequenceNumber"]
    assert published.signal is Signal.HOLD
    assert published.confidence == 0.0
    assert published.suggested_quantity == 0
    assert published.data_quality is DataQuality.OK
    assert published.reason == "Учебная заглушка HOLD"
    assert isinstance(published.processing_time_ms, int)
    assert published.processing_time_ms >= 0
    assert published.metadata == {}

    assert stats.processed_candles == 1
    assert stats.published_recommendations == 1
    assert stats.last_sequence_number == candle_event["payload"]["sequenceNumber"]


def test_publish_failure_propagates_and_does_not_advance_counters(
    identity: ServiceIdentity,
    candle_event: dict[str, Any],
) -> None:
    candle = parse_candle_event(candle_event)
    stats = ServiceStats(instance_id="instance-1", started_at="2026-10-14T07:55:00Z")
    use_case = ProcessCandleUseCase(
        publisher=FailingRecommendationPublisher(),
        identity=identity,
        stats=stats,
    )

    with pytest.raises(RuntimeError, match="Не удалось опубликовать рекомендацию"):
        use_case.handle_candle(candle)

    assert stats.processed_candles == 0
    assert stats.published_recommendations == 0
    assert stats.last_sequence_number is None


def test_send_heartbeat_uses_current_stats(identity: ServiceIdentity) -> None:
    stats = ServiceStats(instance_id="instance-42", started_at="2026-10-14T07:55:00Z")
    stats.record_candle_processed(51)

    publisher = FakeHeartbeatPublisher()
    use_case = SendHeartbeatUseCase(
        publisher=publisher,
        identity=identity,
        stats=stats,
    )

    use_case.execute()

    assert len(publisher.heartbeats) == 1
    hb = publisher.heartbeats[0]
    assert hb.account_id == identity.account_id
    assert hb.group_id == identity.group_id
    assert hb.strategy_id == identity.strategy_id
    assert hb.service_name == identity.service_name
    assert hb.instance_id == "instance-42"
    assert hb.started_at == "2026-10-14T07:55:00Z"
    assert hb.status == "UP"
    assert hb.processed_candles == 1
    assert hb.published_recommendations == 1
    assert hb.last_processed_sequence_number == 51
    assert hb.metadata == {"appVersion": identity.app_version}


def test_register_service_handles_registered_and_rejected(
    identity: ServiceIdentity,
) -> None:
    publisher = FakeRegistrationPublisher()
    use_case = RegisterServiceUseCase(publisher=publisher, identity=identity)

    request_id = use_case.send_request()
    assert request_id == "reg-req-1"
    assert publisher.requests == [identity]

    confirmed = RegistrationResult(
        causation_id=request_id,
        correlation_id=request_id,
        account_id=identity.account_id,
        group_id=identity.group_id,
        strategy_id=identity.strategy_id,
        service_name=identity.service_name,
        status=RegistrationStatus.REGISTERED,
        reason="Account service has been registered.",
    )
    assert use_case.is_matching_result(confirmed, request_id) is True
    assert use_case.handle_result(confirmed) is True

    rejected = RegistrationResult(
        causation_id=request_id,
        correlation_id=request_id,
        account_id=identity.account_id,
        group_id=identity.group_id,
        strategy_id=identity.strategy_id,
        service_name=identity.service_name,
        status=RegistrationStatus.REJECTED,
        reason="Invalid secretKey",
    )
    assert use_case.handle_result(rejected) is False
