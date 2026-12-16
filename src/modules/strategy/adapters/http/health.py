from typing import Any

from fastapi import APIRouter, Request

router = APIRouter()


@router.get("/health")
async def health_check(request: Request) -> dict[str, Any]:
    """Возвращает состояние сервиса и подключения к брокеру без авторизации."""
    worker = getattr(request.app.state, "worker", None)
    if worker is None:
        raw_status, error_details = "DOWN", "Not started"
    else:
        raw_status, error_details = worker.get_health()

    broker_status = "UP" if raw_status == "UP" else "DOWN"
    broker_info: dict[str, str] = {"status": broker_status}
    if error_details:
        broker_info["details"] = str(error_details)

    service_status = "UP" if broker_status == "UP" else "DEGRADED"

    return {
        "status": service_status,
        "service": str(getattr(request.app.state, "service_name", "momentum-strategy")),
        "version": str(getattr(request.app.state, "app_version", "1.0.0")),
        "components": {
            "messageBroker": broker_info,
        },
    }
