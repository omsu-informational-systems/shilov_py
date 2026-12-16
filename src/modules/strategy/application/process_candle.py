import logging
import time
import uuid

from src.modules.strategy.application.identity import ServiceIdentity
from src.modules.strategy.application.ports import (
    CandleHandlerPort,
    RecommendationPublisherPort,
)
from src.modules.strategy.application.stats import ServiceStats
from src.modules.strategy.core.entities import (
    Candle,
    DataQuality,
    Recommendation,
    Signal,
)

logger = logging.getLogger("strategy.candles")


class ProcessCandleUseCase(CandleHandlerPort):
    """Сценарий обработки закрытой свечи и публикации рекомендации HOLD."""

    def __init__(
        self,
        publisher: RecommendationPublisherPort,
        identity: ServiceIdentity,
        stats: ServiceStats,
    ) -> None:
        self.publisher = publisher
        self.identity = identity
        self.stats = stats

    def handle_candle(self, candle: Candle) -> Recommendation:
        """Формирует рекомендацию по свече, публикует её и обновляет статистику."""
        started_at = time.perf_counter()

        logger.info(
            "event=candle_received eventId=%s correlationId=%s runId=%s "
            "ticker=%s seq=%s close=%s volume=%s sessionPhase=%s",
            candle.event_id,
            candle.correlation_id,
            candle.run_id,
            candle.instrument.ticker,
            candle.sequence_number,
            candle.close,
            candle.volume,
            candle.session_phase.value,
        )

        recommendation = Recommendation(
            recommendation_id=str(uuid.uuid4()),
            source_event_id=candle.event_id,
            correlation_id=candle.correlation_id,
            run_id=candle.run_id,
            strategy_id=self.identity.strategy_id,
            account_id=self.identity.account_id,
            group_id=self.identity.group_id,
            instrument=candle.instrument.ticker,
            sequence_number=candle.sequence_number,
            signal=Signal.HOLD,
            confidence=0.0,
            suggested_quantity=0,
            data_quality=DataQuality.OK,
            reason="Учебная заглушка HOLD",
            processing_time_ms=max(0, int((time.perf_counter() - started_at) * 1000)),
            metadata={},
        )

        published_event_id = self.publisher.publish_recommendation(recommendation)
        self.stats.record_candle_processed(candle.sequence_number)

        logger.info(
            "event=recommendation_published eventId=%s recommendationId=%s "
            "sourceEventId=%s correlationId=%s runId=%s ticker=%s seq=%s "
            "signal=%s processingTimeMs=%s",
            published_event_id,
            recommendation.recommendation_id,
            recommendation.source_event_id,
            recommendation.correlation_id,
            recommendation.run_id,
            recommendation.instrument,
            recommendation.sequence_number,
            recommendation.signal.value,
            recommendation.processing_time_ms,
        )

        return recommendation
