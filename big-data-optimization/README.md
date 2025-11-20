# Big Data Optimization Demo Platform

**Big Data Optimization Demo Platform** — практичний стек для дипломної роботи *«Підвищення ефективності зберігання та обробки великих даних у хмарних платформах»*. Система демонструє повний цикл оптимізації: від генерації даних до запуску експериментів і побудови дашбордів моніторингу.

## 📚 Зміст

- [Огляд](#-огляд)
- [Архітектурна діаграма](#-архітектурна-діаграма)
- [Запуск інфраструктури](#-запуск-інфраструктури)
- [Генерація даних](#-генерація-даних)
- [API та приклади використання](#-api-та-приклади-використання)
- [Експериментальний pipeline](#-експериментальний-pipeline)
- [Моніторинг та візуалізація](#-моніторинг-та-візуалізація)
- [Структура репозиторію](#-структура-репозиторію)
- [Подальші кроки](#-подальші-кроки)

## 🔍 Огляд

Платформа дозволяє:

- **Tier Management** — автоматичне переміщення даних між `hot`, `warm`, `cold` сховищами на основі частоти доступів, розміру та віку.
- **Compression Optimization** — вибір оптимального алгоритму стиснення з урахуванням компромісу CPU/Storage.
- **Partitioning Strategies** — дослідження різних стратегій партиціювання з PySpark.
- **Format Benchmarking** — порівняння CSV/Parquet/ORC/Delta Lake за часом читання, запису та обсягом.
- **Monitoring** — Prometheus + Grafana для збору метрик і візуалізації результатів.

## 🏗 Архітектурна діаграма

```text
                ┌────────────────────┐
                │     FastAPI API    │◄─────────────┐
                │  (Storage/Compression│             │
  HTTP (REST)   │      Optimizer)     │             │ Prometheus metrics
       │        └─────────▲──────────┘             │
       │                  │                        │
       ▼                  │                        ▼
┌────────────┐   S3 API   │             ┌─────────────────────┐
│    UI /    │────────────┼────────────▶│     Prometheus      │
│   Client   │            │             └─────────▲───────────┘
└────────────┘            │                       │
                          │                       │
                          ▼                       │
                ┌────────────────────┐            │
                │      MinIO         │            │
                │ (hot/warm/cold)    │◄───────────┘
                └─────────▲──────────┘
                          │
                          │        Spark jobs
                          ▼      (compression, partitioning)
                ┌────────────────────┐
                │    Apache Spark    │
                └─────────▲──────────┘
                          │
                          │ Metadata (benchmarks, tier stats)
                          ▼
                ┌────────────────────┐
                │    PostgreSQL      │
                └────────────────────┘

                ┌────────────────────┐
                │      Grafana       │
                └────────────────────┘
```

## 🚀 Запуск інфраструктури

1. Скопіюйте змінні середовища та при потребі оновіть їх:

```bash
cp .env.example .env
```

2. Запустіть стек:

```bash
docker compose up -d --build
```

3. Перевірте активні сервіси:

```bash
docker compose ps
```

### Доступ до сервісів

| Сервіс      | URL                          |
|-------------|------------------------------|
| FastAPI     | http://localhost:8000/docs   |
| MinIO       | http://localhost:9001        |
| Prometheus  | http://localhost:9090        |
| Grafana     | http://localhost:3000        |

## 🧪 Генерація даних

Скрипт `data/sample_generator.py` створює три синтетичні набори (e-commerce, IoT, logs) з підтримкою сезонності та аномалій:

```bash
python data/sample_generator.py --datasets ecommerce iot logs --target-gb 0.1
```

Файли зберігаються в `data/datasets/`.

## 🔌 API та приклади використання

FastAPI сервіс надає REST-ендпоїнти для оптимізації.

### Компресія

```bash
curl -X POST http://localhost:8000/optimize/compression \
  -H "Content-Type: application/json" \
  -d '{
        "source_path": "s3a://hot/ecommerce_raw",
        "output_path": "s3a://warm/ecommerce_optimized",
        "tier": "warm"
      }'
```

**Відповідь**

```json
{
  "dataset": "s3a://hot/ecommerce_raw",
  "best_algorithm": "zstd",
  "characteristics": {
    "data_type": "mixed",
    "file_size_mb": 512,
    "read_ratio": 0.7,
    "write_ratio": 0.3
  },
  "benchmarks": [
    {"algorithm": "zstd", "compression_ratio": 0.32, "read_speed": 0.82, ...}
  ],
  "rationale": "Selected zstd based on mixed data..."
}
```

### Tier Recommendation

```bash
curl -X POST http://localhost:8000/tiers/recommendation \
  -H "Content-Type: application/json" \
  -d '{
        "source_path": "s3a://warm/ecommerce_optimized",
        "tier": "warm"
      }'
```

**Відповідь**

```json
{
  "dataset": "s3a://warm/ecommerce_optimized",
  "current_tier": "warm",
  "recommended_tier": "hot",
  "confidence": 0.73,
  "rationale": "High access frequency and recent data favours HOT tier..."
}
```

### Tier Migration

```bash
curl -X POST http://localhost:8000/tiers/migrate \
  -H "Content-Type: application/json" \
  -d '{
        "source_path": "s3a://warm/ecommerce_optimized",
        "tier": "cold"
      }'
```

## 🧪 Експериментальний pipeline

Скрипт `scripts/run_experiments.sh` запускає бенчмарки послідовно:

```bash
bash scripts/run_experiments.sh
```

1. **Compression** — тестує `snappy`, `gzip`, `lz4`, `zstd`, `brotli` і зберігає результати в PostgreSQL.
2. **Format Comparison** — вимірює час/обсяг для CSV, Parquet, ORC, Delta.
3. **Partitioning** — порівняння стратегій (`hash`, `range`, `adaptive`).
4. **Tier Management** — оцінка вартості зберігання та міграцій.

Після завершення створюється звіт `reports/summary.md`.

## 📊 Моніторинг та візуалізація

### Prometheus

API експортує метрики:

- `data_processed_bytes_total`
- `compression_ratio`
- `tier_migration_seconds_bucket`
- `storage_cost_dollars{tier}`
- `query_latency_seconds`

### Grafana

Дашборд `monitoring/grafana/dashboards/optimization_dashboard.json` включає:

- **Storage Overview** — обсяг та вартість по tier.
- **Performance Metrics** — latency p50/p95/p99, throughput, CPU/Memory.
- **Optimization Metrics** — compression ratios, міграції, патерни доступів.
- **Cost Analysis** — вартість та savings.

Імпорт дашборда:

1. Зайдіть у Grafana → Dashboards → Import.
2. Завантажте JSON файл або вставте його вміст.

## 📁 Структура репозиторію

```text
big-data-optimization/
├── api/                     # FastAPI сервіс (оптимізація, метрики)
├── benchmarks/              # Бенчмарки (compression, partitioning, formats, tier)
├── data/                    # Генератори даних та датасети
├── monitoring/              # Prometheus і Grafana конфіги
├── scripts/                 # Пайплайни експериментів, генерація звітів
├── spark/                   # PySpark job-и та ноутбуки
├── docs/                    # Детальна документація (ARCHITECTURE.md, API.md, RESULTS.md)
└── docker-compose.yml       # Оркестрація сервісів
```

## 📈 Подальші кроки

- [ ] Підключити реальні метрики доступів та обсягів до API (`PostgreSQL` → `tier_manager`).
- [ ] Додати ML-модель для прогнозу гарячих наборів даних.
- [ ] Реалізувати автоскейлінг Spark worker-ів.
- [ ] Завершити фінальний звіт у `docs/RESULTS.md`.
- [ ] Додати end-to-end тести API та Spark job-ів.

---

🧑‍💻 **Автор**: *Василь Лященко*  
📄 Ліцензія: MIT (можна додати файл `LICENSE` за потреби)

