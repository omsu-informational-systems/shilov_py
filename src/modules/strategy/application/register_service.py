import logging

from src.modules.strategy.application.identity import ServiceIdentity
from src.modules.strategy.application.ports import RegistrationPublisherPort
from src.modules.strategy.core.entities import RegistrationResult, RegistrationStatus

logger = logging.getLogger("strategy.registration")


class RegisterServiceUseCase:
    """Сценарий регистрации сервиса на платформе и обработки результата."""

    def __init__(
        self,
        publisher: RegistrationPublisherPort,
        identity: ServiceIdentity,
    ) -> None:
        self.publisher = publisher
        self.identity = identity

    def send_request(self) -> str:
        """Публикует запрос регистрации и возвращает его eventId."""
        request_event_id = self.publisher.publish_registration_request(self.identity)
        logger.info(
            "event=sending_registration eventId=%s accountId=%s groupId=%s strategyId=%s",
            request_event_id,
            self.identity.account_id,
            self.identity.group_id,
            self.identity.strategy_id,
        )
        return request_event_id

    def is_matching_result(
        self, result: RegistrationResult, request_event_id: str
    ) -> bool:
        """Проверяет, относится ли ответ регистрации к текущему сервису."""
        return (
            result.causation_id == request_event_id
            or result.account_id == self.identity.account_id
        )

    def handle_result(self, result: RegistrationResult) -> bool:
        """Фиксирует итог регистрации и возвращает True при подтверждении."""
        if result.status == RegistrationStatus.REGISTERED:
            logger.info(
                'event=registration_confirmed accountId=%s status=%s reason="%s"',
                result.account_id,
                result.status.value,
                result.reason,
            )
            return True

        logger.error(
            'event=registration_rejected accountId=%s status=%s reason="%s"',
            result.account_id,
            result.status.value,
            result.reason,
        )
        return False
