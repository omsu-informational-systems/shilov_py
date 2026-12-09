# Правила работы для ИИ-агентов

## 1. Контекст проекта
- Это сервис торговой стратегии **Momentum** (`momentum-strategy`) на Python (FastAPI + `confluent-kafka`), который взаимодействует с учебной торговой платформой преподавателя через Apache Kafka.
- `docs/platform/` — источник истины по JSON-контрактам, топикам и протоколу платформы (главы 1–10, особенно 5–10).
- `docs/tasks/` — учебные задания преподавателя (1–5).
- Обе директории (`docs/platform/` и `docs/tasks/`) локальные, добавлены в `.gitignore` и не должны попадать в Git.

## 2. Режим обучения и работа с Git
- Работай строго по одному этапу или заданию за раз. Не забегай в следующие задания без явного запроса.
- Перед нетривиальными изменениями кратко объясняй пользователю, что и зачем делается.
- Все изменения вноси в новой ветке от `develop` (`chore/...`, `refactor/...`, `feat/...`, `fix/...`) и оставляй их **незакоммиченными**, чтобы пользователь мог просмотреть diff и сделать коммит самостоятельно.
- **Никогда** не выполняй `git commit` и `git push` без явной просьбы пользователя.
- Формат коммитов проекта — Conventional Commits (`feat:`, `fix:`, `refactor:`, `test:`, `docs:`, `chore:`), PR в `develop`, затем в `main`.

## 3. Чистая архитектура (правило зависимостей)
Зависимости направлены строго внутрь: `adapters -> application -> core`.

- `src/modules/strategy/core/` — **чистый домен**:
  - Доменные сущности (`Decimal` для цен и денежных сумм, имена полей в `snake_case`), перечисления, инварианты, чистая логика стратегии и состояние окна.
  - Запрещено импортировать `src.config`, `confluent_kafka`, `fastapi`, `json`, `os`, драйверы БД, а также `application/` и `adapters/`.
- `src/modules/strategy/application/` — **сценарии использования (use cases)**:
  - Оркестрация бизнес-сценариев, доменные порты (интерфейсы без терминов Kafka/SQL), `ServiceIdentity`, `ServiceStats`.
  - Запрещено импортировать `src.config`, `confluent_kafka`, `fastapi` и `adapters/`.
- `src/modules/strategy/adapters/` — **инфраструктура и ввод-вывод**:
  - JSON-схемы конверта и payload (camelCase, маппинг wire ↔ domain, подстановка `secretKey`), Kafka продюсер/консьюмер, HTTP-контроллер (`/health`), репозитории PostgreSQL и миграции.
- `src/main.py` — только **composition root** (сборка зависимостей и запуск сервиса).
- `src/config.py` — загрузка переменных окружения (инфраструктурный слой).

## 4. Предметные правила платформы
- Все цены и денежные суммы внутри сервиса — только `Decimal` (не `float`); при сериализации в JSON передаются десятичными строками.
- **Запрещено** логировать и отдавать наружу (в том числе в `/health`) `secretKey`, пароль Kafka, строки подключения с паролями, полный JSON регистрации или рекомендации и стектрейсы с секретами.
- Журналирование — в структурированном формате `event=<name> key=value` с полями `eventId`, `correlationId`, `runId`, `ticker`, `seq`.
- Ручной `commit` offset (`enable.auto.commit = False`) выполнять строго после сохранения состояния и подтверждённой доставки рекомендации брокеру.
- Состояние стратегии изолировать по `(runId, ticker)`, внутридневные показатели — по `tradingDate`.
- Сохранять цепочку связывания (`correlationId`, `causationId`, `sourceEventId`, `runId`, `sequenceNumber`) и стабильный `recommendationId` при повторной отправке.

## 5. Команды разработки и проверки
- Установка зависимостей: `poetry install`
- Тесты: `poetry run pytest`
- Линтер: `poetry run ruff check .`
- Проверка типов: `poetry run mypy src`
- Запуск в контейнере: `docker compose up -d --build` / `docker compose down`

## 6. Документация
- При изменении архитектуры, контрактов или поведения сервиса актуализируй `docs/architecture.md`, `docs/use-cases.md`, `docs/project-requirements.md`, `docs/project-description.md` и `.env.example`.
