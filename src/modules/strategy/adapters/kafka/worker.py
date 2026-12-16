import json
import logging
import threading
import time

from confluent_kafka import Consumer

from src.config import AppConfig
from src.modules.strategy.adapters.kafka.schemas import (
    MessageValidationError,
    parse_candle_event,
    parse_registration_result,
    validate_envelope_structure,
)
from src.modules.strategy.adapters.kafka.settings import build_consumer_config
from src.modules.strategy.application.ports import CandleHandlerPort
from src.modules.strategy.application.register_service import RegisterServiceUseCase
from src.modules.strategy.application.send_heartbeat import SendHeartbeatUseCase

logger = logging.getLogger("strategy.consumer")


class KafkaWorker:
    """Транспортный воркер Kafka: регистрация, heartbeat, чтение свечей и commit offset."""

    def __init__(
        self,
        config: AppConfig,
        register_use_case: RegisterServiceUseCase,
        heartbeat_use_case: SendHeartbeatUseCase,
        candle_handler: CandleHandlerPort,
    ) -> None:
        self.cfg = config
        self.register_use_case = register_use_case
        self.heartbeat_use_case = heartbeat_use_case
        self.candle_handler = candle_handler

        self.status: str = "DOWN"
        self.error_details: str | None = "Not connected"
        self.stop_event = threading.Event()

    def get_health(self) -> tuple[str, str | None]:
        """Возвращает текущее состояние подключения к брокеру."""
        return self.status, self.error_details

    def _build_consumer(self, group_suffix: str) -> Consumer:
        return Consumer(build_consumer_config(self.cfg, group_suffix))

    def _wait_assignment(self, consumer: Consumer, timeout: float = 30.0) -> None:
        deadline = time.monotonic() + timeout
        while not consumer.assignment() and not self.stop_event.is_set():
            if time.monotonic() > deadline:
                raise TimeoutError("Таймаут назначения партиций")
            consumer.poll(0.2)

    def _await_registration(self, reg_consumer: Consumer) -> tuple[bool, bool]:
        """Ожидает подтверждения или отказа регистрации в топике ответов."""
        request_event_id = self.register_use_case.send_request()
        deadline = time.monotonic() + 45.0

        while not self.stop_event.is_set():
            if time.monotonic() > deadline:
                raise TimeoutError("Не получен ответ регистрации за 45 секунд")

            msg = reg_consumer.poll(0.2)
            if msg is None:
                continue
            if msg.error():
                raise RuntimeError(f"Ошибка чтения регистрации: {msg.error().code()}")

            try:
                raw_event = json.loads(msg.value())
                validate_envelope_structure(raw_event)
            except (json.JSONDecodeError, TypeError, MessageValidationError) as err:
                logger.warning("event=registration_message_skipped error=%s", err)
                reg_consumer.commit(message=msg, asynchronous=False)
                continue

            if raw_event.get("eventType") != "account.registration.result":
                reg_consumer.commit(message=msg, asynchronous=False)
                continue

            try:
                result = parse_registration_result(raw_event)
            except MessageValidationError as err:
                logger.warning("event=registration_result_invalid error=%s", err)
                reg_consumer.commit(message=msg, asynchronous=False)
                continue

            if not self.register_use_case.is_matching_result(result, request_event_id):
                reg_consumer.commit(message=msg, asynchronous=False)
                continue

            reg_consumer.commit(message=msg, asynchronous=False)
            if self.register_use_case.handle_result(result):
                return True, False

            self.status = "DOWN"
            self.error_details = f"Registration rejected: {result.reason}"
            return False, True

        return False, False

    def _consume_candles(self, candle_consumer: Consumer) -> None:
        """Основной цикл чтения свечей и периодической отправки heartbeat."""
        next_heartbeat = 0.0

        while not self.stop_event.is_set():
            if time.monotonic() >= next_heartbeat:
                try:
                    self.heartbeat_use_case.execute()
                except Exception as hb_err:  # noqa: BLE001
                    logger.warning("event=heartbeat_failed error=%s", hb_err)
                next_heartbeat = time.monotonic() + 5.0

            msg = candle_consumer.poll(0.2)
            if msg is None:
                continue
            if msg.error():
                raise RuntimeError(f"Ошибка чтения свечей: {msg.error().code()}")

            try:
                event = json.loads(msg.value())
            except Exception as json_err:  # noqa: BLE001
                logger.warning("event=malformed_json_skipped error=%s", json_err)
                candle_consumer.commit(message=msg, asynchronous=False)
                continue

            try:
                validate_envelope_structure(event)
            except MessageValidationError as val_err:
                logger.warning(
                    'event=envelope_validation_failed error="%s" raw="%s"',
                    val_err,
                    str(event)[:150],
                )
                candle_consumer.commit(message=msg, asynchronous=False)
                continue

            if event.get("eventType") == "market.candle.closed":
                try:
                    candle = parse_candle_event(event)
                except MessageValidationError as payload_err:
                    logger.warning(
                        'event=candle_payload_validation_failed eventId=%s error="%s"',
                        event.get("eventId"),
                        payload_err,
                    )
                    candle_consumer.commit(message=msg, asynchronous=False)
                    continue

                self.candle_handler.handle_candle(candle)

            candle_consumer.commit(message=msg, asynchronous=False)

    def run_loop(self) -> None:
        """Устойчивый цикл подключения, регистрации и обработки потока свечей."""
        while not self.stop_event.is_set():
            reg_consumer: Consumer | None = None
            candle_consumer: Consumer | None = None
            try:
                logger.info(
                    "event=consumer_connecting bootstrap=%s",
                    self.cfg.bootstrap_servers,
                )
                reg_consumer = self._build_consumer("reg")
                reg_consumer.subscribe([self.cfg.reg_result_topic])
                self._wait_assignment(reg_consumer)

                registered, rejected = self._await_registration(reg_consumer)
                if rejected:
                    self.stop_event.wait(30)
                    continue
                if not registered:
                    continue

                self.status = "UP"
                self.error_details = None

                candle_consumer = self._build_consumer("candles")
                candle_consumer.subscribe([self.cfg.candle_topic])
                self._wait_assignment(candle_consumer)

                logger.info(
                    "event=subscribed_to_candles topic=%s groupId=%s.candles",
                    self.cfg.candle_topic,
                    self.cfg.kafka_group_id,
                )
                self._consume_candles(candle_consumer)

            except Exception as exc:  # noqa: BLE001
                self.status = "DOWN"
                self.error_details = type(exc).__name__
                logger.error(
                    'event=kafka_worker_error type=%s details="%s" retryInSec=5',
                    type(exc).__name__,
                    exc,
                )
            finally:
                if candle_consumer is not None:
                    candle_consumer.close()
                if reg_consumer is not None:
                    reg_consumer.close()

            if not self.stop_event.is_set():
                self.stop_event.wait(5)
