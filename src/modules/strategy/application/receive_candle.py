import logging
import time
import uuid

from src.config import AppConfig

from ..core.entities import (
    CandleClosedPayload,
    DataQuality,
    MessageEnvelope,
    RecommendationCreatedPayload,
    SignalType,
)
from ..ports.interfaces import CandleHandlerPort, MessagePublisherPort

logger = logging.getLogger("strategy.candles")


class ReceiveCandleUseCase(CandleHandlerPort):
    def __init__(self, publisher: MessagePublisherPort, config: AppConfig) -> None:
        self.publisher = publisher
        self.config = config
        self.processed_candles: int = 0
        self.published_recommendations: int = 0
        self.last_sequence_number: int | None = None

    def handle_candle(
        self, event_id: str, correlation_id: str, candle: CandleClosedPayload
    ) -> None:
        started_at = time.perf_counter()

        logger.info(
            "event=candle_received eventId=%s correlationId=%s runId=%s "
            "ticker=%s seq=%s close=%s volume=%s sessionPhase=%s",
            event_id,
            correlation_id,
            candle.runId,
            candle.instrument.ticker,
            candle.sequenceNumber,
            candle.close,
            candle.volume,
            candle.sessionPhase,
        )

        recommendation = RecommendationCreatedPayload(
            recommendationId=str(uuid.uuid4()),
            sourceEventId=event_id,
            runId=candle.runId,
            secretKey=self.config.secret_key,
            strategyId=self.config.strategy_id,
            accountId=self.config.account_id,
            groupId=self.config.group_id,
            instrument=candle.instrument.ticker,
            sequenceNumber=candle.sequenceNumber,
            signal=SignalType.HOLD.value,
            confidence=0.0,
            suggestedQuantity=0,
            dataQuality=DataQuality.OK.value,
            reason="Учебная заглушка HOLD",
            processingTimeMs=max(
                0, int((time.perf_counter() - started_at) * 1000)
            ),
            metadata={},
        )

        envelope = MessageEnvelope(
            eventType="strategy.recommendation.created",
            producer=self.config.service_name,
            payload=recommendation.to_dict(),
            correlationId=correlation_id,
            causationId=event_id,
        )

        # Публикуем до возврата из обработчика: KafkaConsumerAdapter
        # подтвердит offset только после успешной отправки.
        self.publisher.publish(
            topic=self.config.rec_created_topic,
            key=event_id,
            envelope=envelope,
        )

        self.processed_candles += 1
        self.published_recommendations += 1
        self.last_sequence_number = candle.sequenceNumber

        logger.info(
            "event=recommendation_published eventId=%s recommendationId=%s "
            "sourceEventId=%s correlationId=%s runId=%s ticker=%s seq=%s "
            "signal=%s processingTimeMs=%s",
            envelope.eventId,
            recommendation.recommendationId,
            recommendation.sourceEventId,
            correlation_id,
            recommendation.runId,
            recommendation.instrument,
            recommendation.sequenceNumber,
            recommendation.signal,
            recommendation.processingTimeMs,
        )
