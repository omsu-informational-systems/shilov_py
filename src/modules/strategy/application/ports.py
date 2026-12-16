from abc import ABC, abstractmethod

from src.modules.strategy.application.identity import ServiceIdentity
from src.modules.strategy.core.entities import Candle, Heartbeat, Recommendation


class RecommendationPublisherPort(ABC):
    """Порт публикации торговой рекомендации во внешнюю шину событий."""

    @abstractmethod
    def publish_recommendation(self, recommendation: Recommendation) -> str:
        """Публикует рекомендацию и возвращает eventId отправленного сообщения."""


class RegistrationPublisherPort(ABC):
    """Порт отправки запроса регистрации сервиса на платформе."""

    @abstractmethod
    def publish_registration_request(self, identity: ServiceIdentity) -> str:
        """Отправляет запрос регистрации и возвращает eventId запроса."""


class HeartbeatPublisherPort(ABC):
    """Порт периодической отправки сигнала состояния сервиса."""

    @abstractmethod
    def publish_heartbeat(self, heartbeat: Heartbeat) -> None:
        """Публикует снимок состояния сервиса."""


class CandleHandlerPort(ABC):
    """Входной порт сценария обработки закрытой свечи."""

    @abstractmethod
    def handle_candle(self, candle: Candle) -> Recommendation:
        """Обрабатывает доменную свечу и возвращает сформированную рекомендацию."""
