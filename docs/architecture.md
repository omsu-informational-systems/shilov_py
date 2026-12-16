# Архитектурные схемы сервиса (C4 Model)

## 1. Контекстная схема (System Context)
Место сервиса `momentum-strategy` среди пользователей и внешних систем.

```mermaid
flowchart LR
    Student["Студент (Разработчик / Оператор)"]
    Service["Сервис momentum-strategy"]
    Kafka[("Apache Kafka (SASL_SSL)")]
    Platform["Преподавательская платформа"]
    Market["Поставщик рыночных данных"]
    Teacher["Преподаватель"]

    Student -- "Настройка .env, Docker, GET /health" --> Service
    Service -- "Запрос регистрации, heartbeat, рекомендации" --> Kafka
    Kafka -- "Статус регистрации, свечи, результаты сделок" --> Service

    Kafka <--> Platform
    Market -- "Исторические и текущие свечи" --> Platform
    Teacher -- "Прогоны, темы и портфели (UI)" --> Platform
```

### Каналы обмена через Kafka
| Направление | Топик | Событие (`eventType`) | Назначение |
|---|---|---|---|
| Сервис -> Kafka | `account.registration.request` | `account.registration.request` | Регистрация студента, стратегии и сервиса |
| Kafka -> Сервис | `account.registration.result` | `account.registration.result` | Подтверждение `REGISTERED` или отказ `REJECTED` |
| Сервис -> Kafka | `account.service.heartbeat` | `account.service.heartbeat` | Пульс работоспособности каждые ~5 с |
| Kafka -> Сервис | `CANDLE_TOPIC` | `market.candle.closed` | Входящий поток закрытых рыночных свечей |
| Сервис -> Kafka | `strategy.recommendation.created` | `strategy.recommendation.created` | Исходящая торговая рекомендация (`BUY`/`SELL`/`HOLD`) |
| Kafka -> Сервис | `strategy.recommendation.result` | `strategy.recommendation.result` | Результат исполнения и состояние портфеля |

---

## 2. Крупноузловая компонентная схема (Component Diagram)
Модульная структура сервиса по принципам Чистой Архитектуры: зависимости направлены строго внутрь (`Adapters -> Application -> Core`).

```mermaid
flowchart LR
    Operator["Оператор / Docker"]
    Kafka[("Apache Kafka")]
    DB[("PostgreSQL (Задание 5, план)")]

    subgraph Service ["Сервис momentum-strategy (FastAPI)"]
        subgraph Adapters ["Adapters (Ввод-вывод)"]
            HttpHealth["HTTP Health (adapters/http/health.py)"]
            KafkaWorker["Kafka Worker (adapters/kafka/worker.py)"]
            KafkaPub["Kafka Publisher & Schemas (adapters/kafka/publisher.py, schemas.py)"]
        end

        subgraph Application ["Application (Сценарии и порты)"]
            UseCases["Use Cases & Ports (process_candle, register_service, send_heartbeat, ports, stats)"]
        end

        subgraph Core ["Core (Домен)"]
            Domain["Сущности и правила (core/entities.py)"]
        end
    end

    Operator -- "GET /health" --> HttpHealth
    HttpHealth -. "Статус подключения" .-> KafkaWorker

    Kafka -- "События свечей и регистрации" --> KafkaWorker
    KafkaWorker -- "Доменные объекты" --> UseCases
    UseCases -- "Через порты" --> KafkaPub
    KafkaPub -- "JSON-конверты" --> Kafka

    UseCases --> Domain
    UseCases -. "План (Задание 5)" .-> DB
```

### Зоны ответственности узлов
| Компонент | Файлы | Зона ответственности |
|---|---|---|
| Точка сборки и конфиг | `src/main.py`, `src/config.py` | Загрузка `.env`, сборка зависимостей в `lifespan`, запуск и остановка воркера |
| HTTP-адаптер | `adapters/http/health.py` | Неавторизованный эндпоинт `GET /health` |
| Kafka-воркер и настройки | `adapters/kafka/worker.py`, `settings.py` | `SASL_SSL`-подключение, подписки, `poll()`, переподключение, ручной `commit` offset |
| Kafka-паблишер и схемы | `adapters/kafka/publisher.py`, `schemas.py` | Единый `Producer`, Pydantic wire-схемы, валидация JSON, подстановка `secretKey` |
| Сценарии и порты | `application/*.py` | Оркестрация регистрации, `heartbeat`, обработки свечей; абстрактные порты и `ServiceStats` |
| Доменное ядро | `core/entities.py` | Чистые сущности (`Candle`, `Recommendation`, `Decimal`), перечисления и инварианты |
