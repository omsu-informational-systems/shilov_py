import threading
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone


def utc_now() -> str:
    """Возвращает текущее время UTC в формате ISO 8601 с суффиксом Z."""
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


@dataclass(frozen=True)
class ServiceStatsSnapshot:
    """Потокобезопасный снимок диагностических счетчиков сервиса."""

    instance_id: str
    started_at: str
    processed_candles: int
    published_recommendations: int
    last_sequence_number: int | None


class ServiceStats:
    """Потокобезопасное хранилище статистики обработки для heartbeat и мониторинга."""

    def __init__(
        self,
        instance_id: str | None = None,
        started_at: str | None = None,
    ) -> None:
        self._lock = threading.Lock()
        self._instance_id = instance_id or str(uuid.uuid4())
        self._started_at = started_at or utc_now()
        self._processed_candles = 0
        self._published_recommendations = 0
        self._last_sequence_number: int | None = None

    def record_candle_processed(self, sequence_number: int) -> None:
        """Фиксирует успешно обработанную свечу и опубликованную рекомендацию."""
        with self._lock:
            self._processed_candles += 1
            self._published_recommendations += 1
            self._last_sequence_number = sequence_number

    def snapshot(self) -> ServiceStatsSnapshot:
        """Возвращает согласованный снимок текущих показателей."""
        with self._lock:
            return ServiceStatsSnapshot(
                instance_id=self._instance_id,
                started_at=self._started_at,
                processed_candles=self._processed_candles,
                published_recommendations=self._published_recommendations,
                last_sequence_number=self._last_sequence_number,
            )

    @property
    def instance_id(self) -> str:
        return self.snapshot().instance_id

    @property
    def started_at(self) -> str:
        return self.snapshot().started_at

    @property
    def processed_candles(self) -> int:
        return self.snapshot().processed_candles

    @property
    def published_recommendations(self) -> int:
        return self.snapshot().published_recommendations

    @property
    def last_sequence_number(self) -> int | None:
        return self.snapshot().last_sequence_number
