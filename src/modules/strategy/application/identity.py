from dataclasses import dataclass


@dataclass(frozen=True)
class ServiceIdentity:
    """Публичная идентичность сервиса без транспортных и секретных параметров."""

    account_id: str
    account_name: str
    group_id: str
    strategy_id: str
    service_name: str
    app_version: str = "1.0.0"
    strategy_name: str = "Momentum Strategy"
    description: str = "Импульсная стратегия студента"
