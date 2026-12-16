from typing import Any

from src.config import AppConfig


def build_base_kafka_config(config: AppConfig) -> dict[str, Any]:
    """Формирует общие параметры защищенного подключения SASL_SSL к Kafka."""
    kafka_cfg: dict[str, Any] = {
        "bootstrap.servers": config.bootstrap_servers,
        "security.protocol": "SASL_SSL",
        "sasl.mechanism": "SCRAM-SHA-256",
        "sasl.username": config.kafka_username,
        "sasl.password": config.kafka_password,
        "enable.ssl.certificate.verification": True,
        "ssl.endpoint.identification.algorithm": "https",
    }
    if config.kafka_ca_location:
        kafka_cfg["ssl.ca.location"] = config.kafka_ca_location
    return kafka_cfg


def build_producer_config(config: AppConfig) -> dict[str, Any]:
    """Формирует конфигурацию идемпотентного продюсера Kafka."""
    return {
        **build_base_kafka_config(config),
        "enable.idempotence": True,
    }


def build_consumer_config(config: AppConfig, group_suffix: str) -> dict[str, Any]:
    """Формирует конфигурацию консьюмера Kafka с ручным коммитом offset."""
    return {
        **build_base_kafka_config(config),
        "group.id": f"{config.kafka_group_id}.{group_suffix}",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "allow.auto.create.topics": False,
    }
