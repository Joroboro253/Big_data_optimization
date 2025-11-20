# API Specification

## Базові відомості

- Базовий URL: `http://localhost:8000`
- Усі ендпоїнти повертають JSON і підтримують `Content-Type: application/json`
- Swagger / OpenAPI: `http://localhost:8000/docs`

> **Примітка.** Внутрішній сервіс FastAPI має кілька окремих ендпоїнтів (`/optimize/compression`, `/tiers/recommendation`, тощо). 
> У цьому документі вони описані як агреговані маршрути з префіксом `/api/*`, які можна реалізувати на API Gateway або 
> використовувати напряму з відповідними внутрішніми викликами.

## Ендпоїнти

### POST `/api/optimize`

Запускає оптимізацію даних: стискання, партиціювання, оновлення tier’у. Агрегує результати Spark job-ів і рекомендацій менеджера сховищ.

#### Запит

| Поле | Тип | Обов’язково | Опис |
|------|-----|-------------|------|
| `dataset` | `string` | ✔ | S3/MinIO шлях до датасету (`s3a://hot/ecommerce_raw`). |
| `optimize` | `object` | ✔ | Перелік операцій. |
| `optimize.compression` | `boolean` | ✖ | Запустити оптимізацію стискання. |
| `optimize.partitioning` | `boolean` | ✖ | Запустити оптимізацію партиціювання. |
| `optimize.tiering` | `boolean` | ✖ | Отримати рекомендацію tier та виконати міграцію. |

```json
{
  "dataset": "s3a://hot/ecommerce_raw",
  "optimize": {
    "compression": true,
    "partitioning": true,
    "tiering": true
  }
}
```

#### Відповідь

```json
{
  "dataset": "s3a://hot/ecommerce_raw",
  "compression": {
    "best_algorithm": "zstd",
    "compression_ratio": 0.32,
    "benchmarks": [
      {"algorithm": "zstd", "compression_ratio": 0.32, "read_speed": 0.81, "write_speed": 0.74}
    ]
  },
  "partitioning": {
    "recommended_columns": ["event_date", "country"],
    "outputs": ["s3a://warm/ecommerce_partitioned"]
  },
  "tier": {
    "current": "warm",
    "recommended": "hot",
    "confidence": 0.73
  }
}
```

#### Коди відповіді

- `200 OK` — оптимізація завершена успішно
- `400 Bad Request` — некоректні аргументи запиту
- `500 Internal Server Error` — помилка Spark або внутрішньої служби

#### Приклад cURL

```bash
curl -X POST http://localhost:8000/api/optimize \
  -H "Content-Type: application/json" \
  -d '{"dataset":"s3a://hot/ecommerce_raw","optimize":{"compression":true,"partitioning":true,"tiering":true}}'
```

---

### GET `/api/metrics`

Повертає агреговані метрики оптимізації, що відображаються на Grafana: throughput, compression ratio, tier migration тривалість, вартість зберігання тощо.

#### Відповідь

```json
{
  "compression_ratio": 0.32,
  "throughput_mb_s": 125.4,
  "query_latency_seconds": {
    "p50": 0.45,
    "p95": 1.02,
    "p99": 1.74
  },
  "storage_cost": {
    "hot": 240.55,
    "warm": 98.31,
    "cold": 14.12
  },
  "tier_migration_seconds": {
    "count": 12,
    "avg": 4.3
  }
}
```

#### Коди відповіді

- `200 OK` — метрики повернено
- `204 No Content` — метрики відсутні (ще не запускали експерименти)
- `500 Internal Server Error` — недоступна БД/Prometheus

#### Приклад cURL

```bash
curl http://localhost:8000/api/metrics
```

---

### POST `/api/tier/migrate`

Ініціює міграцію датасету у вказаний tier (імітує роботу data mover та фіксує метрики міграції).

#### Запит

| Поле | Тип | Обов’язково | Опис |
|------|-----|-------------|------|
| `dataset` | `string` | ✔ | S3/MinIO шлях (`s3a://warm/ecommerce_partitioned`). |
| `target_tier` | `string` | ✔ | Один із `hot`, `warm`, `cold`. |

```json
{
  "dataset": "s3a://warm/ecommerce_partitioned",
  "target_tier": "cold"
}
```

#### Відповідь

```json
{
  "dataset": "s3a://warm/ecommerce_partitioned",
  "target_tier": "cold",
  "status": "queued",
  "requested_at": "2025-11-09T21:05:44.052Z"
}
```

#### Коди відповіді

- `202 Accepted` — міграція поставлена в чергу
- `400 Bad Request` — невідомий tier
- `404 Not Found` — датасет не знайдено

#### Приклад cURL

```bash
curl -X POST http://localhost:8000/api/tier/migrate \
  -H "Content-Type: application/json" \
  -d '{"dataset":"s3a://warm/ecommerce_partitioned","target_tier":"cold"}'
```

---

### GET `/api/recommendations`

Повертає список рекомендацій оптимізації для зазначеного датасету: tier, алгоритм стискання, формат збереження.

#### Параметри

| Параметр | Тип | Обов’язково | Опис |
|----------|-----|-------------|------|
| `dataset` | `string` | ✔ | S3 шлях (`s3a://hot/ecommerce_raw`). |
| `limit` | `integer` | ✖ (default `3`) | Кількість рекомендацій у відповіді. |

#### Відповідь

```json
{
  "dataset": "s3a://hot/ecommerce_raw",
  "recommendations": [
    {
      "type": "tier",
      "current": "warm",
      "recommended": "hot",
      "confidence": 0.73,
      "rationale": "High access frequency and recent data."
    },
    {
      "type": "compression",
      "current": "snappy",
      "recommended": "zstd",
      "estimated_savings_mb": 95.1
    },
    {
      "type": "format",
      "current": "csv",
      "recommended": "parquet",
      "read_latency_improvement_ms": 380
    }
  ]
}
```

#### Коди відповіді

- `200 OK` — рекомендації знайдено
- `400 Bad Request` — відсутній параметр `dataset`
- `404 Not Found` — немає записів для датасету

#### Приклад cURL

```bash
curl "http://localhost:8000/api/recommendations?dataset=s3a://hot/ecommerce_raw&limit=3"
```

---

## Відповідність внутрішнім ендпоїнтам

| Агрегований маршрут | Внутрішній виклик FastAPI |
|---------------------|---------------------------|
| `POST /api/optimize` | `/optimize/compression`, `/optimize/partitioning`, `/tiers/recommendation`, `/tiers/migrate` |
| `GET /api/metrics` | `/metrics/latest` + Prometheus `/metrics` |
| `POST /api/tier/migrate` | `/tiers/migrate` |
| `GET /api/recommendations` | `/tiers/recommendation` + кеш бенчмарків |

За потреби маршрути `/api/*` можна реалізувати як окремі контролери в FastAPI або через API Gateway (наприклад, Traefik / Nginx) поверх існуючих служб.

