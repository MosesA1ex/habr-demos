# Streamhouse Lab — телеком-кейс

SQL-скрипты к статье на Хабре: **Streamhouse на практике: обработка за секунды, аналитика — нет**

## Что внутри

`streamhouse-demo-full.sql` — полный SQL-скрипт от создания таблиц до аналитических запросов:

1. **Загрузка данных** — генератор на Flink Faker: 500 станций, 100K абонентов, CDR-поток 2000 evt/sec
2. **Обогащение** — 3-way Lookup JOIN через Fluss + тиринг в Paimon каждые 30s
3. **Аналитика через Flink SQL (batch)** — те самые медленные запросы (7-25 сек)
4. **Аналитика через StarRocks** — те же запросы, но в 6-10x быстрее

## Стек

| Компонент | Версия | Роль |
|-----------|--------|------|
| Apache Flink | 1.20.1 | Вычисления, SQL |
| Apache Fluss | 0.8.0 | Горячий слой |
| Apache Paimon | paimon-s3-1.0.0.jar | Холодный слой (Lakehouse) |
| StarRocks | 4.0.6 | OLAP-аналитика |
| MinIO | RELEASE.2025-09-07 | S3-совместимое хранилище |
| ZooKeeper | 3.9.2 | Координация Fluss |

## Как запустить

Стенд: VM 8 vCPU, 32 GB RAM, Docker Compose (7 контейнеров).

```bash
# 1. Flink SQL Client
docker compose exec jobmanager ./sql-client

# 2. Выполнить команды из ЧАСТИ 1 и 2 скрипта

# 3. StarRocks
mysql -h 127.0.0.1 -P 19030 -u root
# Выполнить команды из ЧАСТИ 3B
```

Docker Compose конфиг будет добавлен позже.

## Ссылки

- [Статья на Хабре](https://habr.com/ru/articles/1005394/)
- [Telegram-канал @starrocks_selena](https://t.me/starrocks_selena)
