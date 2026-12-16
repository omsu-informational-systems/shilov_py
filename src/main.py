import logging
import threading
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from src.config import AppConfig
from src.modules.strategy.adapters.http.health import router as health_router
from src.modules.strategy.adapters.kafka.publisher import KafkaMessagePublisher
from src.modules.strategy.adapters.kafka.worker import KafkaWorker
from src.modules.strategy.application.identity import ServiceIdentity
from src.modules.strategy.application.process_candle import ProcessCandleUseCase
from src.modules.strategy.application.register_service import RegisterServiceUseCase
from src.modules.strategy.application.send_heartbeat import SendHeartbeatUseCase
from src.modules.strategy.application.stats import ServiceStats

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("main")


def _build_identity(config: AppConfig) -> ServiceIdentity:
    return ServiceIdentity(
        account_id=config.account_id,
        account_name=config.account_name,
        group_id=config.group_id,
        strategy_id=config.strategy_id,
        service_name=config.service_name,
        app_version=config.app_version,
    )


def create_app(
    config: AppConfig | None = None,
    *,
    start_worker: bool = True,
) -> FastAPI:
    """Composition root: собирает зависимости сервиса при старте приложения."""

    @asynccontextmanager
    async def lifespan(fastapi_app: FastAPI) -> AsyncIterator[None]:
        cfg = config if config is not None else AppConfig.load()
        identity = _build_identity(cfg)
        stats = ServiceStats()
        publisher = KafkaMessagePublisher(cfg)

        register_use_case = RegisterServiceUseCase(
            publisher=publisher,
            identity=identity,
        )
        heartbeat_use_case = SendHeartbeatUseCase(
            publisher=publisher,
            identity=identity,
            stats=stats,
        )
        candle_use_case = ProcessCandleUseCase(
            publisher=publisher,
            identity=identity,
            stats=stats,
        )
        worker = KafkaWorker(
            config=cfg,
            register_use_case=register_use_case,
            heartbeat_use_case=heartbeat_use_case,
            candle_handler=candle_use_case,
        )

        fastapi_app.state.service_name = cfg.service_name
        fastapi_app.state.app_version = cfg.app_version
        fastapi_app.state.worker = worker

        worker_thread: threading.Thread | None = None
        if start_worker:
            logger.info("Запуск фонового потока Kafka...")
            worker_thread = threading.Thread(target=worker.run_loop, daemon=True)
            worker_thread.start()

        try:
            yield
        finally:
            logger.info("Остановка сервиса...")
            worker.stop_event.set()
            if worker_thread and worker_thread.is_alive():
                worker_thread.join(timeout=5)
            publisher.close()

    fastapi_app = FastAPI(lifespan=lifespan)
    if config is not None:
        fastapi_app.state.service_name = config.service_name
        fastapi_app.state.app_version = config.app_version

    fastapi_app.include_router(health_router)
    return fastapi_app


app = create_app()
