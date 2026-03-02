-- Streamhouse Lab — телеком-кейс (CDR, мониторинг качества связи)
-- Flink SQL + Fluss 0.8 + Paimon + StarRocks 4.0.6
-- VM: 8 vCPU, 32 GB RAM, MinIO как S3


-- === ЧАСТЬ 1: Загрузка данных ===
-- Запускать в Flink SQL Client:
--   docker compose exec jobmanager ./sql-client
-- ВАЖНО: все команды Части 1 — в одной сессии,
-- TEMPORARY-таблицы теряются при выходе.


-- Источники: генератор на Flink Faker
-- NB: faker генерит дубли по PK, поэтому rows > уникальных записей

-- ~500 уникальных станций, 12 регионов
CREATE TEMPORARY TABLE source_base_stations (
    station_id    INT,
    station_name  STRING,
    region        STRING,
    capacity      INT
) WITH (
    'connector' = 'faker',
    'number-of-rows' = '5000',
    'rows-per-second' = '5000',
    'fields.station_id.expression' =
        '#{number.numberBetween ''1'',''500''}',
    'fields.station_name.expression' =
        '#{regexify ''BS-[A-Z]{2}[0-9]{3}''}',
    'fields.region.expression' =
        '#{Options.option ''Москва'',''Санкт-Петербург'',''Новосибирск'',''Екатеринбург'',''Казань'',''Нижний Новгород'',''Самара'',''Омск'',''Ростов-на-Дону'',''Краснодар'',''Владивосток'',''Красноярск''}',
    'fields.capacity.expression' =
        '#{number.numberBetween ''200'',''5000''}'
);

-- ~100K абонентов (500K строк, дубли схлопнутся по PK во Fluss)
CREATE TEMPORARY TABLE source_subscribers (
    subscriber_id  INT,
    phone_number   STRING,
    full_name      STRING,
    tariff_plan    STRING,
    region         STRING
) WITH (
    'connector' = 'faker',
    'number-of-rows' = '500000',
    'rows-per-second' = '10000',
    'fields.subscriber_id.expression' =
        '#{number.numberBetween ''1'',''100000''}',
    'fields.phone_number.expression' =
        '#{regexify ''\\\\+79[0-9]{9}''}',
    'fields.full_name.expression' =
        '#{Name.fullName}',
    'fields.tariff_plan.expression' =
        '#{Options.option ''Базовый'',''Стандарт'',''Премиум'',''VIP'',''Бизнес''}',
    'fields.region.expression' =
        '#{Options.option ''Москва'',''Санкт-Петербург'',''Новосибирск'',''Екатеринбург'',''Казань'',''Нижний Новгород'',''Самара'',''Омск'',''Ростов-на-Дону'',''Краснодар'',''Владивосток'',''Красноярск''}'
);

-- CDR-поток: 2000 evt/sec
-- ~20% инцидентов (CALL_DROP + HANDOVER_FAIL), распределение через повтор опций
CREATE TEMPORARY TABLE source_call_events (
    event_id         BIGINT,
    subscriber_id    INT,
    station_id       INT,
    event_type       STRING,
    duration_sec     INT,
    signal_strength  INT
) WITH (
    'connector' = 'faker',
    'rows-per-second' = '2000',
    'fields.event_id.expression' =
        '#{number.numberBetween ''100000000'',''999999999999''}',
    'fields.subscriber_id.expression' =
        '#{number.numberBetween ''1'',''100000''}',
    'fields.station_id.expression' =
        '#{number.numberBetween ''1'',''500''}',
    'fields.event_type.expression' =
        '#{Options.option ''CALL_START'',''CALL_START'',''CALL_START'',''CALL_END'',''CALL_END'',''CALL_END'',''CALL_DROP'',''HANDOVER_FAIL'',''SMS'',''DATA_SESSION''}',
    'fields.duration_sec.expression' =
        '#{number.numberBetween ''0'',''3600''}',
    'fields.signal_strength.expression' =
        '#{number.numberBetween ''-120'',''-50''}'
);


-- Fluss каталог + целевые таблицы
CREATE CATALOG fluss_catalog WITH (
    'type' = 'fluss',
    'bootstrap.servers' = 'coordinator-server:9123'
);
USE CATALOG fluss_catalog;

-- PK-таблица: станции
CREATE TABLE base_stations (
    station_id    INT NOT NULL,
    station_name  STRING,
    region        STRING,
    capacity      INT,
    PRIMARY KEY (station_id) NOT ENFORCED
);

-- PK-таблица: абоненты
CREATE TABLE subscribers (
    subscriber_id  INT NOT NULL,
    phone_number   STRING,
    full_name      STRING,
    tariff_plan    STRING,
    region         STRING,
    PRIMARY KEY (subscriber_id) NOT ENFORCED
);

-- CDR-события (PK по event_id, ptime для lookup join)
CREATE TABLE call_events (
    event_id         BIGINT,
    subscriber_id    INT NOT NULL,
    station_id       INT NOT NULL,
    event_type       STRING,
    duration_sec     INT,
    signal_strength  INT,
    event_time       TIMESTAMP(3),
    ptime AS PROCTIME(),
    PRIMARY KEY (event_id) NOT ENFORCED
);


-- Загрузка: справочники (finite) + CDR (infinite stream)
-- STATEMENT SET запускает всё одним джобом
EXECUTE STATEMENT SET
BEGIN
    INSERT INTO base_stations
    SELECT * FROM `default_catalog`.`default_database`.source_base_stations;

    INSERT INTO subscribers
    SELECT * FROM `default_catalog`.`default_database`.source_subscribers;

    INSERT INTO call_events
    SELECT
        event_id, subscriber_id, station_id,
        event_type, duration_sec, signal_strength,
        CURRENT_TIMESTAMP
    FROM `default_catalog`.`default_database`.source_call_events;
END;


-- === ЧАСТЬ 2: Обогащение (3-way Lookup JOIN) ===
-- ВАЖНО: сначала запустить тиринг-сервис в отдельном терминале!
--
--   docker compose exec jobmanager /opt/flink/bin/flink run \
--     /opt/flink/opt/fluss-flink-tiering-0.8.0-incubating.jar \
--     --fluss.bootstrap.servers coordinator-server:9123 \
--     --datalake.format paimon \
--     --datalake.paimon.metastore filesystem \
--     --datalake.paimon.warehouse s3://paimon/warehouse \
--     --datalake.paimon.s3.endpoint http://minio:9000 \
--     --datalake.paimon.s3.access-key admin \
--     --datalake.paimon.s3.secret-key password \
--     --datalake.paimon.s3.path.style.access true
--
-- Новая сессия sql-client (предыдущая может быть занята):
--   docker compose exec jobmanager ./sql-client

CREATE CATALOG fluss_catalog WITH (
    'type' = 'fluss',
    'bootstrap.servers' = 'coordinator-server:9123'
);
USE CATALOG fluss_catalog;

-- enriched_events: результат обогащения, с тирингом в Paimon каждые 30s
CREATE TABLE enriched_events (
    event_id          BIGINT,
    subscriber_id     INT NOT NULL,
    station_id        INT NOT NULL,
    event_type        STRING,
    duration_sec      INT,
    signal_strength   INT,
    event_time        TIMESTAMP(3),
    subscriber_name   STRING,
    phone_number      STRING,
    tariff_plan       STRING,
    station_name      STRING,
    station_region    STRING,
    source_commit_ts  TIMESTAMP(3),
    PRIMARY KEY (event_id) NOT ENFORCED
) WITH (
    'table.datalake.enabled' = 'true',
    'table.datalake.freshness' = '30s'
);

-- 3-way lookup join: CDR + subscriber + station
INSERT INTO enriched_events
SELECT
    e.event_id,
    e.subscriber_id,
    e.station_id,
    e.event_type,
    e.duration_sec,
    e.signal_strength,
    e.event_time,
    s.full_name        AS subscriber_name,
    s.phone_number,
    s.tariff_plan,
    bs.station_name,
    bs.region           AS station_region,
    CURRENT_TIMESTAMP   AS source_commit_ts
FROM call_events e
LEFT JOIN subscribers FOR SYSTEM_TIME AS OF e.ptime AS s
    ON e.subscriber_id = s.subscriber_id
LEFT JOIN base_stations FOR SYSTEM_TIME AS OF e.ptime AS bs
    ON e.station_id = bs.station_id;


-- === ЧАСТЬ 3A: Аналитика — Flink SQL (batch) ===
-- Новая сессия: docker compose exec jobmanager ./sql-client
-- Дождитесь пару минут, чтобы в Paimon накопились данные

CREATE CATALOG fluss_catalog WITH (
    'type' = 'fluss',
    'bootstrap.servers' = 'coordinator-server:9123'
);
USE CATALOG fluss_catalog;
SET 'execution.runtime-mode' = 'batch';
SET 'sql-client.execution.result-mode' = 'tableau';


-- Сколько событий накопилось?
-- (спойлер: ~7-12 сек на 1.6M строк — batch job каждый раз заново)
SELECT COUNT(*) AS total_events
FROM `enriched_events$lake`;


-- TOP-10 VIP по инцидентам (subscriber_id <= 1000 = "золотая тысяча")
SELECT
    subscriber_id,
    subscriber_name,
    tariff_plan,
    COUNT(*) AS incidents,
    SUM(CASE WHEN event_type = 'CALL_DROP' THEN 1 ELSE 0 END) AS drops,
    SUM(CASE WHEN event_type = 'HANDOVER_FAIL' THEN 1 ELSE 0 END) AS handover_fails,
    ROUND(AVG(CAST(signal_strength AS DOUBLE)), 1) AS avg_signal
FROM `enriched_events$lake`
WHERE subscriber_id <= 1000
  AND event_type IN ('CALL_DROP', 'HANDOVER_FAIL')
GROUP BY subscriber_id, subscriber_name, tariff_plan
ORDER BY incidents DESC
LIMIT 10;


-- Тепловая карта по регионам
SELECT
    station_region,
    COUNT(*) AS total_events,
    SUM(CASE WHEN event_type IN ('CALL_DROP', 'HANDOVER_FAIL')
        THEN 1 ELSE 0 END) AS failures,
    ROUND(
        SUM(CASE WHEN event_type IN ('CALL_DROP', 'HANDOVER_FAIL')
            THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2
    ) AS failure_rate_pct,
    ROUND(AVG(CAST(signal_strength AS DOUBLE)), 1) AS avg_signal
FROM `enriched_events$lake`
GROUP BY station_region
ORDER BY failure_rate_pct DESC;


-- Тренд по часам
-- каждый из этих запросов ~15-25 сек, для дашборда с 30s refresh — не вариант
SELECT
    DATE_FORMAT(event_time, 'yyyy-MM-dd HH:00') AS hour_bucket,
    COUNT(*) AS events,
    SUM(CASE WHEN event_type = 'CALL_DROP' THEN 1 ELSE 0 END) AS drops,
    ROUND(AVG(CAST(signal_strength AS DOUBLE)), 1) AS avg_signal
FROM `enriched_events$lake`
GROUP BY DATE_FORMAT(event_time, 'yyyy-MM-dd HH:00')
ORDER BY hour_bucket DESC
LIMIT 10;


-- === ЧАСТЬ 3B: Аналитика — StarRocks ===
-- mysql -h 127.0.0.1 -P 19030 -u root
-- (streaming-джобы в Flink продолжают работать, не останавливаем)
CREATE EXTERNAL CATALOG paimon_lake
PROPERTIES (
    "type" = "paimon",
    "paimon.catalog.type" = "filesystem",
    "paimon.catalog.warehouse" = "s3://paimon/warehouse",
    "aws.s3.endpoint" = "http://minio:9000",
    "aws.s3.access_key" = "admin",
    "aws.s3.secret_key" = "password",
    "aws.s3.enable_path_style_access" = "true"
);


-- Те же запросы — сравниваем скорость
-- SELECT * FROM paimon_lake.fluss.enriched_events LIMIT 5;  -- sanity check

SELECT COUNT(*) AS total_events
FROM paimon_lake.fluss.enriched_events;
-- ^ 1.2 сек vs 7-12 сек через Flink

SELECT
    subscriber_name,
    tariff_plan,
    COUNT(*) AS incidents,
    SUM(CASE WHEN event_type = 'CALL_DROP' THEN 1 ELSE 0 END) AS drops,
    ROUND(AVG(signal_strength), 1) AS avg_signal
FROM paimon_lake.fluss.enriched_events
WHERE subscriber_id <= 1000
  AND event_type IN ('CALL_DROP', 'HANDOVER_FAIL')
GROUP BY subscriber_id, subscriber_name, tariff_plan
ORDER BY incidents DESC
LIMIT 10;

SELECT
    station_region,
    COUNT(*) AS total_events,
    SUM(CASE WHEN event_type IN ('CALL_DROP', 'HANDOVER_FAIL')
        THEN 1 ELSE 0 END) AS failures,
    ROUND(
        SUM(CASE WHEN event_type IN ('CALL_DROP', 'HANDOVER_FAIL')
            THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2
    ) AS failure_rate_pct,
    ROUND(AVG(signal_strength), 1) AS avg_signal
FROM paimon_lake.fluss.enriched_events
GROUP BY station_region
ORDER BY failure_rate_pct DESC;

SELECT
    DATE_FORMAT(event_time, '%Y-%m-%d %H:00') AS hour_bucket,
    COUNT(*) AS events,
    SUM(CASE WHEN event_type = 'CALL_DROP' THEN 1 ELSE 0 END) AS drops,
    ROUND(AVG(signal_strength), 1) AS avg_signal
FROM paimon_lake.fluss.enriched_events
GROUP BY hour_bucket
ORDER BY hour_bucket DESC
LIMIT 10;

-- Freshness: сколько секунд между записью и доступностью в Paimon
-- разброс 2-37 сек зависит от момента запроса относительно тиринга
SELECT
    COUNT(*) AS total_rows,
    MAX(source_commit_ts) AS latest_event,
    NOW() AS query_time,
    TIMESTAMPDIFF(SECOND, MAX(source_commit_ts), NOW()) AS freshness_sec
FROM paimon_lake.fluss.enriched_events;
