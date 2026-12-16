from src.modules.strategy.application.identity import ServiceIdentity
from src.modules.strategy.application.ports import HeartbeatPublisherPort
from src.modules.strategy.application.stats import ServiceStats, utc_now
from src.modules.strategy.core.entities import Heartbeat


class SendHeartbeatUseCase:
    """Сценарий формирования и отправки периодического сигнала состояния."""

    def __init__(
        self,
        publisher: HeartbeatPublisherPort,
        identity: ServiceIdentity,
        stats: ServiceStats,
    ) -> None:
        self.publisher = publisher
        self.identity = identity
        self.stats = stats

    def execute(self) -> None:
        """Собирает текущий снимок статистики и публикует heartbeat."""
        snap = self.stats.snapshot()
        heartbeat = Heartbeat(
            account_id=self.identity.account_id,
            group_id=self.identity.group_id,
            strategy_id=self.identity.strategy_id,
            service_name=self.identity.service_name,
            instance_id=snap.instance_id,
            status="UP",
            started_at=snap.started_at,
            sent_at=utc_now(),
            processed_candles=snap.processed_candles,
            published_recommendations=snap.published_recommendations,
            last_processed_sequence_number=snap.last_sequence_number,
            metadata={"appVersion": self.identity.app_version},
        )
        self.publisher.publish_heartbeat(heartbeat)
