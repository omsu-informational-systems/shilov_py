import json
import logging

from confluent_kafka import Producer

from src.config import AppConfig
from src.modules.strategy.adapters.kafka.schemas import (
    MessageEnvelopeDTO,
    build_heartbeat_envelope,
    build_recommendation_envelope,
    build_registration_envelope,
)
from src.modules.strategy.adapters.kafka.settings import build_producer_config
from src.modules.strategy.application.identity import ServiceIdentity
from src.modules.strategy.application.ports import (
    HeartbeatPublisherPort,
    RecommendationPublisherPort,
    RegistrationPublisherPort,
)
from src.modules.strategy.core.entities import Heartbeat, Recommendation

logger = logging.getLogger("strategy.producer")


class KafkaMessagePublisher(
    RecommendationPublisherPort,
    RegistrationPublisherPort,
    HeartbeatPublisherPort,
):
    """Единый Kafka-адаптер публикации исходящих событий платформы."""

    def __init__(self, config: AppConfig) -> None:
        self.cfg = config
        self.producer = Producer(build_producer_config(config))

    def _publish(
        self,
        topic: str,
        key: str,
        envelope: MessageEnvelopeDTO,
        *,
        flush_timeout: float = 5.0,
        log_event: bool = True,
    ) -> str:
        delivered_errors: list[object] = []

        def _delivery_report(err: object, _msg: object) -> None:
            if err is not None:
                delivered_errors.append(err)

        payload_bytes = json.dumps(
            envelope.model_dump(),
            ensure_ascii=False,
        ).encode("utf-8")

        self.producer.produce(
            topic=topic,
            key=key.encode("utf-8"),
            value=payload_bytes,
            on_delivery=_delivery_report,
        )

        remaining = self.producer.flush(timeout=flush_timeout)
        if remaining > 0 or delivered_errors:
            error_msg = delivered_errors[0] if delivered_errors else "таймаут доставки"
            raise RuntimeError(
                f"Не удалось доставить сообщение в топик {topic}: {error_msg}"
            )

        if log_event:
            logger.info(
                "event=message_published topic=%s eventType=%s eventId=%s",
                topic,
                envelope.eventType,
                envelope.eventId,
            )

        return envelope.eventId

    def publish_recommendation(self, recommendation: Recommendation) -> str:
        envelope = build_recommendation_envelope(
            recommendation=recommendation,
            secret_key=self.cfg.secret_key,
            producer=self.cfg.service_name,
        )
        return self._publish(
            topic=self.cfg.rec_created_topic,
            key=recommendation.source_event_id,
            envelope=envelope,
            flush_timeout=5.0,
        )

    def publish_registration_request(self, identity: ServiceIdentity) -> str:
        envelope = build_registration_envelope(
            identity=identity,
            secret_key=self.cfg.secret_key,
        )
        return self._publish(
            topic=self.cfg.reg_request_topic,
            key=identity.service_name,
            envelope=envelope,
            flush_timeout=5.0,
        )

    def publish_heartbeat(self, heartbeat: Heartbeat) -> None:
        envelope = build_heartbeat_envelope(
            heartbeat=heartbeat,
            secret_key=self.cfg.secret_key,
        )
        self._publish(
            topic=self.cfg.heartbeat_topic,
            key=heartbeat.service_name,
            envelope=envelope,
            flush_timeout=1.0,
            log_event=False,
        )

    def close(self) -> None:
        self.producer.flush(timeout=2.0)
