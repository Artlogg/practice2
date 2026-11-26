# Практическая №2 — Streaming vs Batch

**Автор:** Кадыров Артур Рустамович. **Вариант:** 2.

[Отчёт](отчет.md) · [Схема PNG](architecture.png) · [Исходник draw.io](architecture.drawio)

Компактный стенд: PostgreSQL 16 и Python 3.12 с psycopg 3.2.9.
Kafka, Spark, Flink и Lakehouse для этого варианта не развёрнуты.

## Запуск

Для новой копии проекта:

```powershell
git clone https://github.com/Artlogg/practice2.git
Set-Location practice2
```

Далее из папки проекта в PowerShell, при работающем Docker Desktop:

```powershell
# Только для новой установки: создать локальный пароль.
if (-not (Test-Path .env)) {
    "POSTGRES_PASSWORD=$([guid]::NewGuid().ToString('N'))" |
        Set-Content .env -Encoding ascii
}
docker compose up -d --build
docker compose ps
```

При первом создании volume PostgreSQL выполняет sql/01_schema.sql.
.env не публикуется. Данные находятся в volume telemetry_data, управляемом Docker.
Проект размещён на D; расположение данных Docker определяется настройками Docker Desktop.

## Проверка

```powershell
& .\scripts\verify.ps1
```

Скрипт временно останавливает фоновый worker, запускает детерминированный
сценарий на отдельном device_id и возвращает worker в рабочее состояние.
Ожидается result=PASS. Старые тестовые запуски не удаляются.

Проверяются перестановки событий, повторы до и после обработки, позднее событие,
коррекция batch-отчёта, карантин некорректного значения и конфликта event_id,
откат транзакции до commit и последующая повторная обработка.

Реальный останов/запуск worker с сохранённой pending-записью проверен отдельно:
[до](results/restart-before.json), [после](results/restart-after.json).

## Посмотреть данные

```powershell
docker compose exec postgres psql -U student -d telemetry
```

Внутри psql:

```sql
SELECT receipt_id, status, reason FROM inbox ORDER BY receipt_id;
SELECT * FROM live_daily ORDER BY day, device_id;
SELECT * FROM daily_reports ORDER BY day, device_id;
SELECT * FROM quarantine;
```

Выход из psql: `\q`. В DBeaver: PostgreSQL, localhost:5433,
database=telemetry, user=student, пароль — из локального .env.

## Управление

```powershell
# Обновить материализованный batch-отчёт.
docker compose run --rm worker python app.py batch

# Посмотреть работу обработчика.
docker compose logs --tail 30 worker

# Остановить с сохранением данных.
docker compose stop

# Возобновить существующие контейнеры.
docker compose start
```

## Гарантии и ограничения

inbox сохраняет каждую принятую доставку. events содержит уникальное событие по
event_id. Запись events и изменение статуса inbox атомарны. Одинаковый ID с другим
содержимым идёт в conflict, а не заменяет исходное событие.

Время суток определяется по event_time в UTC. Поздние события не отбрасываются.
live_daily — SQL-представление, актуальное на момент чтения; daily_reports —
снимок, обновляемый командой batch. Планировщик ночного запуска не развёрнут.

Гарантия относится к подтверждённой записи в PostgreSQL, сбоям обработчика
и повторной доставке. Отказ диска, потеря volume, высокодоступная репликация,
а также надёжность ещё не принятого источника не моделировались.
Это учебная микробатчевая реализация, а не высоконагруженный stream engine.

## Файлы

- docker-compose.yml — два контейнера с лимитами памяти 384 и 192 MiB.
- app/app.py — приём, обработчик, batch и генератор тестовых событий.
- sql/ — структура БД и запросы просмотра.
- results/ — результаты проверок.
- scripts/verify.ps1 — воспроизводимая проверка.
- architecture.drawio, architecture.png — схема.
- отчет.md — отчёт по форме задания.
