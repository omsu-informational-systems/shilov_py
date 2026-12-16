import json
import uuid
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest

from src.modules.strategy.adapters.kafka.schemas import (
    build_heartbeat_envelope,
    build_recommendation_envelope,
    build_registration_envelope,
    parse_candle_event,
    parse_registration_result,
    validate_envelope_structure,
)
from src.modules.strategy.application.identity import ServiceIdentity
from src.modules.strategy.core.entities import (
    DataQuality,
    Heartbeat,
    Recommendation,
    RegistrationStatus,
    SessionPhase,
    Signal,
)

FIXTURES_DIR = Path(__file__).parent / "fixtures"


@pytest.fixture
def identity() -> ServiceIdentity:
    return ServiceIdentity(
        account_id="ivanov-ii",
        account_name="Иванов Иван",
        group_id="group-1",
        strategy_id="hold-ivanov",
        service_name="strategy-ivanov",
        app_version="1.0.0",
    )


@pytest.fixture
def candle_event() -> dict[str, Any]:
    with (FIXTURES_DIR / "candle_closed.json").open(encoding="utf-8") as fixture:
        return json.load(fixture)


def test_parse_candle_event_maps_decimal_prices_and_domain_fields(
    candle_event: dict[str, Any],
) -> None:
    validate_envelope_structure(candle_event)
    candle = parse_candle_event(candle_event)

    assert candle.event_id == "candle-example-51"
    assert candle.correlation_id == "run-example-SBER-000051"
    assert candle.run_id == "run-example"
    assert candle.group_id == "market"
    assert candle.instrument.ticker == "SBER"
    assert candle.instrument.currency == "RUB"
    assert candle.instrument.lot_size == 10
    assert candle.timeframe == "1m"
    assert candle.sequence_number == 51
    assert candle.candle_time == "2026-04-01T08:00:00Z"
    assert candle.trading_date == "2026-04-01"
    assert candle.session_phase is SessionPhase.MAIN_SESSION
    assert candle.open == Decimal("281.10")
    assert candle.high == Decimal("281.80")
    assert candle.low == Decimal("280.90")
    assert candle.close == Decimal("281.40")
    assert candle.volume == 150000
    assert candle.is_warmup is False


def test_build_recommendation_envelope_matches_platform_contract(
    identity: ServiceIdentity,
) -> None:
    recommendation = Recommendation(
        recommendation_id="rec-51",
        source_event_id="candle-example-51",
        correlation_id="run-example-SBER-000051",
        run_id="run-example",
        strategy_id=identity.strategy_id,
        account_id=identity.account_id,
        group_id=identity.group_id,
        instrument="SBER",
        sequence_number=51,
        signal=Signal.HOLD,
        confidence=0.0,
        suggested_quantity=0,
        data_quality=DataQuality.OK,
        reason="Учебная заглушка HOLD",
        processing_time_ms=4,
        metadata={},
    )

    envelope = build_recommendation_envelope(
        recommendation=recommendation,
        secret_key="platform-key",
        producer=identity.service_name,
    ).model_dump()

    uuid.UUID(envelope["eventId"])
    assert envelope["eventId"] != recommendation.source_event_id
    assert envelope["eventType"] == "strategy.recommendation.created"
    assert envelope["schemaVersion"] == "1.0"
    assert envelope["correlationId"] == "run-example-SBER-000051"
    assert envelope["causationId"] == "candle-example-51"
    assert envelope["producer"] == "strategy-ivanov"

    payload = envelope["payload"]
    assert payload == {
        "recommendationId": "rec-51",
        "sourceEventId": "candle-example-51",
        "runId": "run-example",
        "secretKey": "platform-key",
        "strategyId": "hold-ivanov",
        "accountId": "ivanov-ii",
        "groupId": "group-1",
        "instrument": "SBER",
        "sequenceNumber": 51,
        "signal": "HOLD",
        "confidence": 0.0,
        "suggestedQuantity": 0,
        "dataQuality": "OK",
        "reason": "Учебная заглушка HOLD",
        "processingTimeMs": 4,
        "metadata": {},
    }


def test_registration_and_heartbeat_schemas(identity: ServiceIdentity) -> None:
    reg_envelope = build_registration_envelope(
        identity=identity,
        secret_key="platform-key",
    ).model_dump()

    assert reg_envelope["eventType"] == "account.registration.request"
    assert reg_envelope["schemaVersion"] == "1.0"
    assert reg_envelope["correlationId"] == reg_envelope["eventId"]
    assert reg_envelope["causationId"] is None
    assert reg_envelope["producer"] == "strategy-ivanov"
    assert reg_envelope["payload"]["secretKey"] == "platform-key"
    assert reg_envelope["payload"]["accountId"] == "ivanov-ii"
    assert reg_envelope["payload"]["groupId"] == "group-1"
    assert reg_envelope["payload"]["strategyId"] == "hold-ivanov"
    assert reg_envelope["payload"]["serviceName"] == "strategy-ivanov"

    raw_reg_result = {
        "eventId": "reg-result-1",
        "eventType": "account.registration.result",
        "schemaVersion": "1.0",
        "occurredAt": "2026-10-14T07:55:01Z",
        "correlationId": reg_envelope["eventId"],
        "causationId": reg_envelope["eventId"],
        "producer": "platform",
        "payload": {
            "secretKey": "platform-key",
            "accountId": "ivanov-ii",
            "groupId": "group-1",
            "strategyId": "hold-ivanov",
            "serviceName": "strategy-ivanov",
            "status": "REGISTERED",
            "reason": "Account service has been registered.",
        },
    }
    parsed_result = parse_registration_result(raw_reg_result)
    assert parsed_result.causation_id == reg_envelope["eventId"]
    assert parsed_result.status is RegistrationStatus.REGISTERED
    assert parsed_result.account_id == "ivanov-ii"

    heartbeat = Heartbeat(
        account_id=identity.account_id,
        group_id=identity.group_id,
        strategy_id=identity.strategy_id,
        service_name=identity.service_name,
        instance_id="instance-1",
        status="UP",
        started_at="2026-10-14T07:55:00Z",
        sent_at="2026-10-14T07:55:05Z",
        processed_candles=2,
        published_recommendations=2,
        last_processed_sequence_number=52,
        metadata={"appVersion": "1.0.0"},
    )
    hb_envelope = build_heartbeat_envelope(
        heartbeat=heartbeat,
        secret_key="platform-key",
    ).model_dump()

    assert hb_envelope["eventType"] == "account.service.heartbeat"
    assert hb_envelope["producer"] == "strategy-ivanov"
    assert hb_envelope["payload"]["secretKey"] == "platform-key"
    assert hb_envelope["payload"]["instanceId"] == "instance-1"
    assert hb_envelope["payload"]["processedCandles"] == 2
    assert hb_envelope["payload"]["publishedRecommendations"] == 2
    assert hb_envelope["payload"]["lastProcessedSequenceNumber"] == 52
