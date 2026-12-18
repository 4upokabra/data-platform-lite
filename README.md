# data-platform-lite

[![CI](https://github.com/4upokabra/data-platform-lite/actions/workflows/ci.yml/badge.svg)](https://github.com/4upokabra/data-platform-lite/actions/workflows/ci.yml)
[![Pipeline](https://github.com/4upokabra/data-platform-lite/actions/workflows/pipeline.yml/badge.svg)](https://github.com/4upokabra/data-platform-lite/actions/workflows/pipeline.yml)

Пайплайн из открытых данных в аналитические витрины с автоматическими проверками качества.
- Источники: поездки такси Нью-Йорка (NYC TLC, ~3 млн строк в месяц) и «операционный» Postgres со справочником зон, который правит команда эксплуатации.
- Airflow раскладывает данные по слоям ClickHouse `raw → staging → marts`.
- Каждый шаг можно безопасно перезапустить. Витрина не обновляется, если данные не прошли проверки.

**Стек:** Apache Airflow 2.10, Python 3.12, ClickHouse 24.8, PostgreSQL 16, clickhouse-connect + Arrow, Grafana, Docker Compose, GitHub Actions.

## Слои и поток данных

```mermaid
flowchart LR
    TLC[NYC TLC<br/>Parquet за месяц] -->|extract, load_raw| RT[(raw.trips<br/>партиция = месяц)]
    PG[(Postgres ops<br/>zones + updated_at)] -->|инкремент по watermark| RZ[(raw.zones<br/>ReplacingMergeTree)]
    RT -->|очистка, дедуп| ST[(stg.trips)]
    ST -->|проверки| Q{audit}
    Q -->|ok| MS[(marts.*__staging)]
    RZ --> MS
    MS -->|проверки| Q2{audit}
    Q2 -->|REPLACE PARTITION| M[(marts.daily_zone<br/>marts.hourly_demand)]
    Q -. fail .-> A[Telegram]
    Q2 -. fail .-> A
    M --> G[Grafana]
```

| Слой | Таблицы | Что там |
|---|---|---|
| raw | `raw.trips`, `raw.zones` | Источник как есть; партиция `raw.trips` — месяц файла |
| staging | `stg.trips` | Типизированные, очищенные (другие месяцы, нулевые дистанции, отрицательные суммы, dropoff раньше pickup) и дедуплицированные поездки |
| marts | `daily_zone`, `hourly_demand` | День × зона: поездки, выручка, дистанция, время, доля чаевых. Боро × день недели × час |
| meta | `watermarks`, `quality_results`, `task_runs` | Состояние инкремента, все результаты проверок, строки и время каждой задачи |

**DAG-и:**
- `taxi_trips` (`@monthly`, один запуск = один месяц): `extract → load_raw → stage → audit_staging → publish_marts`;
- `ops_incremental` (каждые 15 минут): `sync → audit`.

## Ключевые решения

- **Идемпотентность.** Месяц всегда перезаписывается целиком:
  - raw и staging: `DROP PARTITION` + `INSERT`;
  - витрины: `REPLACE PARTITION`.

  Повтор упавшего запуска и backfill (`airflow dags backfill -s 2024-01-01 -e 2024-06-01 taxi_trips`) не дублируют строки.
- **Write – audit – publish.** Месяц витрины строится в двойнике `__staging` и проверяется там. Только при успехе `REPLACE PARTITION` атомарно подменяет месяц в боевой таблице. Читатели видят старую или новую версию, но никогда не недостроенную.
- **Инкремент по `updated_at`.**
  - Watermark хранится в ClickHouse рядом с данными.
  - Окно перекрытия ловит транзакции, закоммиченные позже.
  - Цель — `ReplacingMergeTree(updated_at)`, поэтому повторная загрузка строки безопасна.
- **Проверки качества как код.** YAML-наборы в стиле SodaCL ([platform_lite/checks/](platform_lite/checks/)):
  - `row_count`, `unique`, `not_null`, `range`, `accepted_values`, `schema`, `coverage_days`, `referential`, `equal` (сверка витрины со staging);
  - `error` останавливает пайплайн (`AirflowFailException`, без бессмысленных ретраев), `warn` только записывается.

  Почему не Great Expectations: он тянет в Airflow-образ десятки зависимостей и часто ломает API, а здесь 150 строк с тем же подходом.
- **Алерты** в Telegram через `on_failure_callback`. Без токена пишутся в лог.

## Запуск

```bash
cp .env.example .env
docker compose up -d --build      # Airflow UI :8081 (admin/admin), Grafana :3000, ClickHouse :8123
docker compose run --rm cli airflow dags test taxi_trips 2024-01-01
docker compose run --rm cli airflow dags test ops_incremental
```

Весь сценарий из CI одной командой: `./scripts/pipeline.sh`.

Тесты: `pip install -r requirements-dev.txt && pytest` (без Airflow). Проверка целостности DAG-ов идёт внутри Airflow-образа: `docker run --rm --entrypoint python <image> -m pytest tests`.

## Результаты

Workflow **Pipeline** прогоняет всё на настоящих данных TLC в GitHub Actions. Файлы лежат в [docs/pipeline/](docs/pipeline/).

**Слои, январь–март 2024** (март загружен через `airflow dags backfill`):

| Месяц | raw | staging | Отсеяно | В витрине |
|---|---|---|---|---|
| 2024-01 | 2 964 624 | 2 869 027 | 3.2% | 2 869 027 |
| 2024-02 | 3 007 526 | 2 900 844 | 3.6% | 2 900 844 |
| 2024-03 | 3 582 628 | 3 439 439 | 4.0% | 3 439 439 |

- **Время.** Весь DAG за месяц занимает **12 с** (`airflow dags test`, с уже скачанным файлом). Загрузка ~3 млн строк в raw — медиана 1.1 с, staging — 1.1 с, публикация витрин — 0.1–0.2 с.
- **Идемпотентность.** Повторный запуск января: в raw 2 964 624 строк до и после.
- **Инкремент.** 7 зон изменены в Postgres, второй запуск `ops_incremental` прочитал **ровно 7 строк**. Новые значения видны в `raw.zones FINAL`.
- **Quality gate.** В феврале «пропали» дни 10–19:
  - staging собрался из битых данных;
  - проверка `every day of the month has trips` упала (19 дней при ожидаемых 28);
  - **витрина не обновилась**: 2 900 844 поездки до и после.

  ([quality-gate.json](docs/pipeline/quality-gate.json))

**Ключ сортировки MergeTree.** Те же 9.2 млн строк в трёх таблицах, медиана 4 тёплых запусков ([bench/order_by.py](bench/order_by.py)):

| Запрос | `ORDER BY tuple()` | `ORDER BY (pickup_at)` | `ORDER BY (pu_location_id, pickup_at)` |
|---|---|---|---|
| Одна зона за неделю | 9.2 млн строк (100%) | 664 тыс. (7.2%) | **41 тыс. (0.4%)** |
| Одна зона по дням за 3 месяца | 9.2 млн (100%) | 9.2 млн (100%) | **451 тыс. (4.9%)** |
| Все зоны за один час | 9.2 млн (100%) | **8 тыс. (0.1%)** | 1.1 млн (12%) |

- Ключ `(зона, время)` выбран под основные запросы дашборда («одна зона за период»): он читает в 225 раз меньше строк, чем таблица без ключа.
- Плата за выбор — срезы «все зоны за час»: здесь выигрывает ключ по времени. Если такие запросы станут частыми, поможет проекция (`PROJECTION`) с другим порядком.
- Время в миллисекундах на таком объёме почти одинаковое (данные в page cache). Разница в прочитанных строках вырастет в разницу во времени на объёмах, которые не помещаются в память.

**Проверки качества.** 20 проверок на 4 запусках месяцев:
- единственная упавшая ошибка — нарочно сломанный февраль;
- предупреждение `tip share is a share` срабатывает на зонах с копеечными тарифами (чаевые больше тарифа в 5 раз). Это реальная особенность данных, а не баг пайплайна, поэтому уровень `warn`.

## Баги, которые нашёл прогон на реальных данных

- **Точность watermark.** `timestamptz` в Postgres хранит микросекунды, а watermark лежал в `DateTime64(3)`. Сохранённое значение всегда чуть старше последней строки, и граничные строки перечитывались **на каждом запуске** (265 вместо 7). Watermark не может быть грубее колонки источника.
- **Месяц ручного запуска.** Для ручного запуска Airflow строит интервал данных, который **заканчивается** на logical date, поэтому `data_interval_start` дал бы предыдущий месяц. Месяц берётся из logical date (для расписания и backfill они совпадают), а для явного выбора есть параметр `month`.
- **Алиас в отчёте.** `countIf(passed) AS passed` перекрыл колонку, и ClickHouse увидел агрегат внутри агрегата.

## Grafana

Дашборд **data-platform-lite** уже лежит в provisioning ([grafana/dashboards](grafana/dashboards)):
- процент прошедших проверок за 7 дней;
- строки, загруженные за сутки;
- строки и длительность каждой задачи;
- таблица упавших проверок;
- поездки по дням из витрины.

## Что бы улучшил дальше

- **dbt** для моделей: зависимости между моделями, документация, тесты рядом с SQL. Сейчас моделей три, и runner из десяти строк проще.
- **Data contracts с источником.** Схема `zones` в Postgres описана в YAML и проверяется в CI операционной команды, а не только у нас после загрузки.
- **Датасеты Airflow (data-aware scheduling).** `taxi_trips` запускается после обновления `raw.zones`, а не по своему расписанию.
- **Сенсор на появление файла TLC** вместо `@monthly`: файлы выходят с задержкой примерно в два месяца.
- **Алерт на аномалию объёма**, например −30% к среднему за 3 месяца, а не только на фиксированные пороги.
- **Хранение сырых файлов** в объектном хранилище (S3, MinIO) вместо тома Airflow; ClickHouse может читать Parquet оттуда напрямую.

## К собесу

Инкрементальная загрузка против полной, идемпотентность и backfill, устройство MergeTree, модели данных, data contracts и data quality: [docs/INTERVIEW.md](docs/INTERVIEW.md).
