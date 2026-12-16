# Торговая стратегия: Momentum

**Автор:** Шилов Игорь  
**Проектный документ:** [docs/project-description.md](docs/project-description.md)  
**Архитектурные схемы:** [docs/architecture.md](docs/architecture.md)

## Управление проектом
- **План работ (Task Tracker):** [GitHub Projects](https://github.com/orgs/omsu-informational-systems/projects/1)

## Назначение сервиса
Сервис принимает поток закрытых рыночных свечей из Apache Kafka и формирует торговые рекомендации (`BUY`, `SELL`, `HOLD`) для учебной платформы. Предварительно выбранная стратегия — **Momentum** (импульсная стратегия по скользящему окну закрытых свечей).

## Требования к окружению
- Docker и Docker Compose;
- Python 3.10+ и Poetry (для локального запуска и проверок без контейнера).

## Настройка и запуск в Docker

1. **Создайте файл окружения** из шаблона и заполните выданные преподавателем параметры:
   ```bash
   cp .env.example .env
   ```

2. **Сборка и запуск контейнера:**
   ```bash
   docker compose up -d --build
   ```

3. **Проверка работоспособности:**
   ```bash
   curl -i http://localhost:8000/health
   ```

4. **Корректное завершение:**
   ```bash
   docker compose down
   ```

## Проверки для разработки
```bash
poetry install
poetry run pytest
poetry run ruff check .
poetry run mypy src
```
