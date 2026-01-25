# Yonder Kafka 4 Project

## Описание проекта

Этот проект представляет собой решение для потоковой обработки данных с использованием Apache Kafka, Debezium и PostgreSQL. Он позволяет отслеживать изменения в базе данных PostgreSQL и передавать их в Kafka для дальнейшей обработки.

## Структура проекта

```
.
├── README.md                 # Этот файл
├── docker-compose.yml        # Конфигурация Docker Compose
├── cmd/
│   └── main/
│       └── main.go           # Простой консьюмер для тестирования
├── infra/
│   ├── kafka-connect/
│   │   ├── Dockerfile        # Dockerfile для Kafka Connect
│   │   ├── kafka-connect.yml # Конфигурация JMX Exporter
│   │   └── jmx_prometheus_javaagent-0.15.0.jar
│   ├── postgres/
│   │   └── custom-config.conf # Конфигурация PostgreSQL
│   ├── prometheus/
│   │   └── prometheus.yml    # Конфигурация Prometheus
│   └── grafana/
│       ├── Dockerfile        # Dockerfile для Grafana
│       ├── config.ini        # Конфигурация Grafana
│       ├── dashboards/
│       │   └── connect.json  # Дашборд для Kafka Connect
│       └── provisioning/
│           ├── dashboards/
│           └── datasources/
├── confluent-hub-components/ # Папка для компонентов Confluent
│   └── debezium-server/      # Необходимо поместить туда Debezium Server
└── connector-truncate.json   # Конфигурация Debezium Connector
```

## Компоненты системы и их взаимосвязи

### 1. Apache Kafka (KRaft режим)
- **Сервис**: `kafka-0`, `kafka-1`, `kafka-2`
- **Описание**: Распределенная платформа для обработки потоков данных
- **Взаимодействие**: 
  - Хранит данные в виде топиков
  - Предоставляет API для producer'ов и consumer'ов
  - Интегрируется с Kafka Connect для получения данных из БД

### 2. Kafka UI
- **Сервис**: `ui`
- **Описание**: Веб-интерфейс для мониторинга Kafka кластера
- **Взаимодействие**: Позволяет просматривать топики, сообщения, консьюмер группы

### 3. Kafka Connect
- **Сервис**: `kafka-connect`
- **Описание**: Сервис для интеграции Kafka с внешними системами
- **Взаимодействие**: 
  - Подключается к PostgreSQL через Debezium
  - Передает изменения в Kafka топики
  - Использует Schema Registry для управления схемами

### 4. Schema Registry
- **Сервис**: `schema-registry`
- **Описание**: Сервис для хранения и управления схемами данных
- **Взаимодействие**: 
  - Хранит схемы Avro для сериализации данных
  - Интегрируется с Kafka Connect и Kafka Producer/Consumer

### 5. PostgreSQL
- **Сервис**: `postgres`
- **Описание**: СУБД для хранения данных
- **Взаимодействие**: 
  - Источник изменений для Debezium
  - Хранит таблицы users и orders для тестирования

### 6. Prometheus
- **Сервис**: `prometheus`
- **Описание**: Система мониторинга и сбора метрик
- **Взаимодействие**: 
  - Собирает метрики из Kafka Connect через JMX
  - Предоставляет API для запроса метрик

### 7. Grafana
- **Сервис**: `grafana`
- **Описание**: Платформа для визуализации метрик
- **Взаимодействие**: 
  - Подключается к Prometheus как источник метрик
  - Отображает дашборды для мониторинга системы

## Запуск решения через Docker Compose

### Требования
- Docker и Docker Compose установлены
- Доступ к портам 8080, 8083, 9090, 9094-9096, 3000

### Шаги запуска

1. **Подготовка среды**:
   ```bash
   # Убедитесь, что вы находитесь в корневой директории проекта
   cd /path/to/yonder_kafka_4
   ```

2. **Запуск контейнеров**:
   ```bash
   docker-compose up -d
   ```

3. **Проверка запущенных сервисов**:
   ```bash
   docker-compose ps
   ```

## Настройки Debezium Connector

### Конфигурация connector-truncate.json

```json
{
  "name": "pg-connector",
  "config": {
    "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
    "database.hostname": "postgres",
    "database.port": "5432",
    "database.user": "postgres",
    "database.password": "postgres",
    "database.dbname": "customers",
    "database.server.name": "customers",
    "table.include.list": "public.users,public.orders",
    "transforms": "unwrap",
    "transforms.unwrap.type": "io.debezium.transforms.ExtractNewRecordState",
    "transforms.unwrap.drop.tombstones": "false",
    "transforms.unwrap.delete.handling.mode": "rewrite",
    "topic.prefix": "customers",
    "topic.creation.enable": "true",
    "topic.creation.default.replication.factor": "-1",
    "topic.creation.default.partitions": "-1",
    "skipped.operations": "none"
  }
}
```

### Команды для работы с коннектором

#### Создание коннектора:
```bash
curl -X POST \
  -H "Content-Type: application/json" \
  --data @connector-truncate.json \
  http://localhost:8083/connectors
```

#### Проверка статуса коннектора:
```bash
curl http://localhost:8083/connectors/pg-connector/status
```

#### Удаление коннектора:
```bash
curl -X DELETE http://localhost:8083/connectors/pg-connector
```

## Создание тестовых таблиц

```sql
CREATE TABLE users (
    id SERIAL PRIMARY KEY,
    name VARCHAR(100),
    email VARCHAR(100),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE orders (
    id SERIAL PRIMARY KEY,
    user_id INT REFERENCES users(id),
    product_name VARCHAR(100),
    quantity INT,
    order_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
```

## Наполнение таблиц тестовыми данными

```sql
BEGIN;
INSERT INTO users (name, email, created_at)
SELECT
    'user_' || gs AS name,
    'user_' || gs || '@example.com' AS email,
    NOW() - (random() * interval '365 days') AS created_at
FROM generate_series(1, 1000000) AS gs;

INSERT INTO orders (user_id, product_name, quantity, order_date)
SELECT
    (random() * 999999 + 1)::int AS user_id,
    'product_' || (random() * 100)::int AS product_name,
    (random() * 10 + 1)::int AS quantity,
    NOW() - (random() * interval '180 days') AS order_date
FROM generate_series(1, 1000000);

COMMIT;
```

## Запуск консьюмера для тестирования

```bash
go run cmd/main/main.go
```

## Доступ к интерфейсам

### Grafana
- Адрес: http://localhost:3000
- Логин: admin
- Пароль: admin

### Prometheus
- Адрес: http://localhost:9090

### Kafka UI
- Адрес: http://localhost:8080

## Подготовка Debezium Server

Папка `confluent-hub-components` должна содержать установленный Debezium Server:
1. Скачайте Debezium Server из официального репозитория
2. Распакуйте его в папку `confluent-hub-components/debezium-server/`
3. Убедитесь, что все необходимые зависимости находятся в этой директории

## Проверка работоспособности

1. **Проверьте запущенные сервисы**:
   ```bash
   docker-compose ps
   ```

2. **Проверьте работу Kafka Connect**:
   ```bash
   curl http://localhost:8083/connectors
   ```

3. **Создайте коннектор**:
   ```bash
   curl -X POST \
     -H "Content-Type: application/json" \
     --data @connector-truncate.json \
     http://localhost:8083/connectors
   ```

4. **Проверьте статус коннектора**:
   ```bash
   curl http://localhost:8083/connectors/pg-connector/status
   ```

5. **Проверьте топики в Kafka UI**:
   - Перейдите на http://localhost:8080
   - Просмотрите созданные топики

6. **Запустите консьюмер**:
   ```bash
   go run cmd/main/main.go
   ```

7. **Проверьте метрики в Grafana**:
   - Перейдите на http://localhost:3000
   - Проверьте дашборды для Kafka Connect и Prometheus

## Остановка и очистка

```bash
# Остановка всех контейнеров
docker-compose down

# Остановка и удаление всех данных
docker-compose down -v