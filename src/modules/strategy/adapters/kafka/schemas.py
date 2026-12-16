import uuid
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from typing import Any

from pydantic import BaseModel, Field

from src.modules.strategy.application.identity import ServiceIdentity
from src.modules.strategy.core.entities import (
    Candle,
    DomainValidationError,
    Heartbeat,
    Instrument,
    Recommendation,
    RegistrationResult,
    RegistrationStatus,
    SessionPhase,
)


class MessageValidationError(Exception):
    """Исключение при нарушении контракта JSON-сообщения платформы."""


def utc_now() -> str:
    """Возвращает текущее время UTC в формате ISO 8601 с суффиксом Z."""
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


class MessageEnvelopeDTO(BaseModel):
    """Единый JSON-конверт платформы для всех событий Kafka."""

    eventId: str
    eventType: str
    schemaVersion: str = "1.0"
    occurredAt: str
    correlationId: str
    causationId: str | None = None
    producer: str
    payload: dict[str, Any]


class RegistrationRequestPayloadDTO(BaseModel):
    """Wire-схема запроса регистрации (account.registration.request)."""

    secretKey: str
    accountId: str
    accountName: str
    groupId: str
    strategyId: str
    strategyName: str
    serviceName: str
    description: str = ""


class HeartbeatPayloadDTO(BaseModel):
    """Wire-схема сигнала состояния сервиса (account.service.heartbeat)."""

    secretKey: str
    accountId: str
    groupId: str
    strategyId: str
    serviceName: str
    instanceId: str
    status: str
    startedAt: str
    sentAt: str
    processedCandles: int
    publishedRecommendations: int
    lastProcessedSequenceNumber: int | None
    metadata: dict[str, Any] = Field(default_factory=dict)


class RecommendationCreatedPayloadDTO(BaseModel):
    """Wire-схема торговой рекомендации (strategy.recommendation.created)."""

    recommendationId: str
    sourceEventId: str
    runId: str
    secretKey: str
    strategyId: str
    accountId: str
    groupId: str
    instrument: str
    sequenceNumber: int
    signal: str
    confidence: float
    suggestedQuantity: int
    dataQuality: str
    reason: str
    processingTimeMs: int
    metadata: dict[str, Any] = Field(default_factory=dict)


def validate_envelope_structure(raw_event: Any) -> dict[str, Any]:
    """Проверяет корневую структуру JSON-конверта платформы."""
    if not isinstance(raw_event, dict):
        raise MessageValidationError("Сообщение не является JSON-объектом")

    required_envelope_fields = (
        "eventId",
        "eventType",
        "schemaVersion",
        "occurredAt",
        "correlationId",
        "producer",
        "payload",
    )
    for field_name in required_envelope_fields:
        if field_name not in raw_event:
            raise MessageValidationError(
                f"Отсутствует обязательное поле конверта: {field_name}"
            )

    if not isinstance(raw_event["payload"], dict):
        raise MessageValidationError("Поле payload должно быть JSON-объектом")

    return raw_event


def _parse_int(value: Any, field_name: str) -> int:
    if isinstance(value, bool):
        raise MessageValidationError(
            f"Поле {field_name} должно быть целым числом: {value}"
        )
    try:
        return int(value)
    except (ValueError, TypeError) as err:
        raise MessageValidationError(
            f"Поле {field_name} должно быть целым числом: {value}"
        ) from err


def _parse_positive_decimal(value: Any, field_name: str) -> Decimal:
    if isinstance(value, bool):
        raise MessageValidationError(
            f"Некорректный десятичный формат цены в поле {field_name}: {value}"
        )
    try:
        parsed = Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError) as err:
        raise MessageValidationError(
            f"Некорректный десятичный формат цены в поле {field_name}: {value}"
        ) from err

    if not parsed.is_finite() or parsed <= 0:
        raise MessageValidationError(
            f"Цена {field_name} должна быть положительной: {parsed}"
        )
    return parsed


def parse_candle_event(raw_event: Any) -> Candle:
    """Валидирует событие market.candle.closed и преобразует его в доменный Candle."""
    envelope = validate_envelope_structure(raw_event)
    payload = envelope["payload"]

    required_fields = (
        "runId",
        "instrument",
        "sequenceNumber",
        "open",
        "high",
        "low",
        "close",
    )
    for field_name in required_fields:
        if field_name not in payload or payload[field_name] is None:
            raise MessageValidationError(
                f"В payload свечи отсутствует обязательное поле: {field_name}"
            )

    instrument_raw = payload.get("instrument")
    if not isinstance(instrument_raw, dict) or not instrument_raw.get("ticker"):
        raise MessageValidationError("Поле instrument должно содержать непустой ticker")

    open_price = _parse_positive_decimal(payload["open"], "open")
    high_price = _parse_positive_decimal(payload["high"], "high")
    low_price = _parse_positive_decimal(payload["low"], "low")
    close_price = _parse_positive_decimal(payload["close"], "close")

    seq = _parse_int(payload["sequenceNumber"], "sequenceNumber")
    lot_size = _parse_int(instrument_raw.get("lotSize", 1), "instrument.lotSize")
    volume = _parse_int(payload.get("volume", 0), "volume")

    raw_phase = payload.get("sessionPhase") or SessionPhase.MAIN_SESSION.value
    try:
        session_phase = SessionPhase(str(raw_phase))
    except ValueError as err:
        raise MessageValidationError(
            f"Неизвестная фаза торговой сессии: {raw_phase}"
        ) from err

    event_id = str(envelope["eventId"])
    correlation_id = str(envelope.get("correlationId") or event_id)

    try:
        instrument = Instrument(
            ticker=str(instrument_raw["ticker"]),
            figi=str(instrument_raw.get("figi", "")),
            currency=str(instrument_raw.get("currency", "RUB")),
            lot_size=lot_size,
        )
        return Candle(
            event_id=event_id,
            correlation_id=correlation_id,
            run_id=str(payload["runId"]),
            instrument=instrument,
            timeframe=str(payload.get("timeframe", "1m")),
            sequence_number=seq,
            candle_time=str(payload.get("candleTime", "")),
            trading_date=str(payload.get("tradingDate", "")),
            session_phase=session_phase,
            open=open_price,
            high=high_price,
            low=low_price,
            close=close_price,
            volume=volume,
            is_warmup=bool(payload.get("isWarmup", False)),
            group_id=str(payload.get("groupId", "market")),
        )
    except DomainValidationError as err:
        raise MessageValidationError(str(err)) from err


def parse_registration_result(raw_event: Any) -> RegistrationResult:
    """Разбирает ответ регистрации (account.registration.result) в доменный объект."""
    if not isinstance(raw_event, dict):
        raise MessageValidationError("Сообщение регистрации не является JSON-объектом")

    payload = raw_event.get("payload")
    if not isinstance(payload, dict):
        raise MessageValidationError("Поле payload ответа регистрации отсутствует")

    required_fields = (
        "accountId",
        "groupId",
        "strategyId",
        "serviceName",
        "status",
    )
    for field_name in required_fields:
        if field_name not in payload or payload[field_name] is None:
            raise MessageValidationError(
                f"В ответе регистрации отсутствует обязательное поле: {field_name}"
            )

    raw_status = str(payload["status"])
    try:
        status = RegistrationStatus(raw_status)
    except ValueError as err:
        raise MessageValidationError(
            f"Неизвестный статус регистрации: {raw_status}"
        ) from err

    return RegistrationResult(
        causation_id=raw_event.get("causationId"),
        correlation_id=raw_event.get("correlationId"),
        account_id=str(payload["accountId"]),
        group_id=str(payload["groupId"]),
        strategy_id=str(payload["strategyId"]),
        service_name=str(payload["serviceName"]),
        status=status,
        reason=str(payload.get("reason") or ""),
    )


def build_registration_envelope(
    identity: ServiceIdentity,
    secret_key: str,
) -> MessageEnvelopeDTO:
    """Формирует wire-конверт для запроса регистрации сервиса."""
    event_id = str(uuid.uuid4())
    payload = RegistrationRequestPayloadDTO(
        secretKey=secret_key,
        accountId=identity.account_id,
        accountName=identity.account_name,
        groupId=identity.group_id,
        strategyId=identity.strategy_id,
        strategyName=identity.strategy_name,
        serviceName=identity.service_name,
        description=identity.description,
    )
    return MessageEnvelopeDTO(
        eventId=event_id,
        eventType="account.registration.request",
        occurredAt=utc_now(),
        correlationId=event_id,
        causationId=None,
        producer=identity.service_name,
        payload=payload.model_dump(),
    )


def build_heartbeat_envelope(
    heartbeat: Heartbeat,
    secret_key: str,
) -> MessageEnvelopeDTO:
    """Формирует wire-конверт для периодического сигнала состояния."""
    event_id = str(uuid.uuid4())
    payload = HeartbeatPayloadDTO(
        secretKey=secret_key,
        accountId=heartbeat.account_id,
        groupId=heartbeat.group_id,
        strategyId=heartbeat.strategy_id,
        serviceName=heartbeat.service_name,
        instanceId=heartbeat.instance_id,
        status=heartbeat.status,
        startedAt=heartbeat.started_at,
        sentAt=heartbeat.sent_at,
        processedCandles=heartbeat.processed_candles,
        publishedRecommendations=heartbeat.published_recommendations,
        lastProcessedSequenceNumber=heartbeat.last_processed_sequence_number,
        metadata=heartbeat.metadata,
    )
    return MessageEnvelopeDTO(
        eventId=event_id,
        eventType="account.service.heartbeat",
        occurredAt=utc_now(),
        correlationId=event_id,
        causationId=None,
        producer=heartbeat.service_name,
        payload=payload.model_dump(),
    )


def build_recommendation_envelope(
    recommendation: Recommendation,
    secret_key: str,
    producer: str,
) -> MessageEnvelopeDTO:
    """Формирует wire-конверт для торговой рекомендации."""
    event_id = str(uuid.uuid4())
    payload = RecommendationCreatedPayloadDTO(
        recommendationId=recommendation.recommendation_id,
        sourceEventId=recommendation.source_event_id,
        runId=recommendation.run_id,
        secretKey=secret_key,
        strategyId=recommendation.strategy_id,
        accountId=recommendation.account_id,
        groupId=recommendation.group_id,
        instrument=recommendation.instrument,
        sequenceNumber=recommendation.sequence_number,
        signal=recommendation.signal.value,
        confidence=recommendation.confidence,
        suggestedQuantity=recommendation.suggested_quantity,
        dataQuality=recommendation.data_quality.value,
        reason=recommendation.reason,
        processingTimeMs=recommendation.processing_time_ms,
        metadata=recommendation.metadata,
    )
    return MessageEnvelopeDTO(
        eventId=event_id,
        eventType="strategy.recommendation.created",
        occurredAt=utc_now(),
        correlationId=recommendation.correlation_id,
        causationId=recommendation.source_event_id,
        producer=producer,
        payload=payload.model_dump(),
    )
