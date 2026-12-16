from dataclasses import dataclass, field
from decimal import Decimal
from enum import Enum
from typing import Any


class DomainValidationError(ValueError):
    """Ошибка нарушения инвариантов доменных сущностей."""


class Signal(str, Enum):
    BUY = "BUY"
    SELL = "SELL"
    HOLD = "HOLD"


class DataQuality(str, Enum):
    OK = "OK"
    DEGRADED = "DEGRADED"


class RegistrationStatus(str, Enum):
    REGISTERED = "REGISTERED"
    REJECTED = "REJECTED"


class SessionPhase(str, Enum):
    OUTSIDE_MAIN_SESSION = "OUTSIDE_MAIN_SESSION"
    MAIN_SESSION_WARMUP = "MAIN_SESSION_WARMUP"
    MAIN_SESSION = "MAIN_SESSION"
    FLATTEN = "FLATTEN"


def _require_non_empty(value: str, field_name: str) -> None:
    if not isinstance(value, str) or not value.strip():
        raise DomainValidationError(f"Поле {field_name} должно быть непустой строкой")


@dataclass(frozen=True)
class Instrument:
    """Финансовый инструмент свечи."""

    ticker: str
    figi: str = ""
    currency: str = "RUB"
    lot_size: int = 1

    def __post_init__(self) -> None:
        _require_non_empty(self.ticker, "instrument.ticker")
        if self.lot_size < 1:
            raise DomainValidationError(
                f"instrument.lot_size должен быть >= 1: {self.lot_size}"
            )


@dataclass(frozen=True)
class Candle:
    """Закрытая рыночная свеча в доменной модели."""

    event_id: str
    correlation_id: str
    run_id: str
    instrument: Instrument
    timeframe: str
    sequence_number: int
    candle_time: str
    trading_date: str
    session_phase: SessionPhase
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    volume: int
    is_warmup: bool = False
    group_id: str = "market"

    def __post_init__(self) -> None:
        _require_non_empty(self.event_id, "event_id")
        _require_non_empty(self.correlation_id, "correlation_id")
        _require_non_empty(self.run_id, "run_id")

        for name, price in (
            ("open", self.open),
            ("high", self.high),
            ("low", self.low),
            ("close", self.close),
        ):
            if not isinstance(price, Decimal) or not price.is_finite() or price <= 0:
                raise DomainValidationError(
                    f"Цена {name} должна быть положительным конечным Decimal: {price}"
                )

        if self.high < self.low:
            raise DomainValidationError(
                f"Цена high ({self.high}) не может быть меньше low ({self.low})"
            )

        if self.volume < 0:
            raise DomainValidationError(f"Объем volume не может быть < 0: {self.volume}")


@dataclass(frozen=True)
class Recommendation:
    """Торговая рекомендация стратегии по конкретной свече."""

    recommendation_id: str
    source_event_id: str
    correlation_id: str
    run_id: str
    strategy_id: str
    account_id: str
    group_id: str
    instrument: str
    sequence_number: int
    signal: Signal
    confidence: float
    suggested_quantity: int
    data_quality: DataQuality
    reason: str
    processing_time_ms: int
    metadata: dict[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        _require_non_empty(self.recommendation_id, "recommendation_id")
        _require_non_empty(self.source_event_id, "source_event_id")
        _require_non_empty(self.correlation_id, "correlation_id")
        _require_non_empty(self.run_id, "run_id")
        _require_non_empty(self.instrument, "instrument")

        if not (0.0 <= self.confidence <= 1.0):
            raise DomainValidationError(
                f"confidence должен быть в диапазоне [0, 1]: {self.confidence}"
            )
        if self.suggested_quantity < 0:
            raise DomainValidationError(
                f"suggested_quantity не может быть < 0: {self.suggested_quantity}"
            )
        if self.processing_time_ms < 0:
            raise DomainValidationError(
                f"processing_time_ms не может быть < 0: {self.processing_time_ms}"
            )


@dataclass(frozen=True)
class RegistrationResult:
    """Результат регистрации сервиса на платформе."""

    causation_id: str | None
    correlation_id: str | None
    account_id: str
    group_id: str
    strategy_id: str
    service_name: str
    status: RegistrationStatus
    reason: str = ""


@dataclass(frozen=True)
class Heartbeat:
    """Снимок состояния сервиса для периодического сигнала платформе."""

    account_id: str
    group_id: str
    strategy_id: str
    service_name: str
    instance_id: str
    status: str
    started_at: str
    sent_at: str
    processed_candles: int
    published_recommendations: int
    last_processed_sequence_number: int | None
    metadata: dict[str, Any] = field(default_factory=dict)
