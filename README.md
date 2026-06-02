# Apache Airflow ETL Orchestration Pipeline

Production-pattern Airflow data pipeline demonstrating **incremental loading**,
**chunked CSV processing**, and **automated data quality monitoring** —
containerised with Docker Compose and PostgreSQL.

---

## Architecture

```
CSV Files / Synthetic Data
         │
         ▼
Apache Airflow (Docker)
         │
    ┌────┴─────────────────────────────┐
    │                                  │
    ▼                                  ▼
incremental_data_processor      data_monitoring_and_reporting
(hourly — XCom stateful)        (6-hourly — quality checks)
         │
         ▼
  csv_processor
  (daily — chunked 10k rows)
         │
         ▼
PostgreSQL (6 domain tables, 875k+ records)
```

---

## DAGs

| DAG | Schedule | Pattern Demonstrated |
|---|---|---|
| `incremental_data_processor` | Hourly | XCom-based stateful incremental loading |
| `data_monitoring_and_reporting` | Every 6 hrs | Data quality checks + JSON reporting |
| `csv_processor` | Daily | Chunked large-file ingestion (10k rows/batch) |
| `simple_csv_to_postgres_dag` | On-demand | Basic CSV → Postgres loader |
| `simple_test_dag` | On-demand | Connectivity smoke test |

---

## Tech Stack

| Component | Tool |
|---|---|
| Orchestration | Apache Airflow 2.9.1 |
| Database | PostgreSQL 13 |
| Containerisation | Docker Compose |
| Language | Python 3.9 |
| Key operators | PythonOperator, PostgresOperator, PostgresHook |

---

## Setup

### Prerequisites
- Docker Desktop installed and running
- Python 3.9+ (for data generation script)

### 1. Configure credentials

```bash
cp .env.example .env
# Edit .env — fill in POSTGRES_PASSWORD, AIRFLOW_SECRET_KEY, AIRFLOW_ADMIN_PASSWORD
```

Generate a strong secret key:
```bash
python -c "import secrets; print(secrets.token_hex(32))"
```

### 2. Generate sample data

```bash
pip install pandas numpy faker
python scripts/generate_sample_data.py
```

This creates the large CSV files in `sample_files/` (excluded from version control).

### 3. Start the stack

```bash
# First run only — initialise the database and create admin user
docker-compose up airflow-init

# Start all services
docker-compose up -d
```

### 4. Access

- **Airflow UI:** http://localhost:8080 — login with `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD` from `.env`
- **pgAdmin:** http://localhost:5050 — login with `PGADMIN_EMAIL` / `PGADMIN_PASSWORD` from `.env`

### 5. Run a DAG

In the Airflow UI, enable and trigger `incremental_data_processor` to start loading data.
Or trigger via CLI:

```bash
docker-compose exec airflow-webserver airflow dags trigger incremental_data_processor
```

### 6. Tear down

```bash
docker-compose down        # stop containers, keep data
docker-compose down -v     # stop containers + delete postgres volume
```

---

## Domain Tables

`incremental_data_processor` creates and loads 6 tables:

- `employees` — HR data: salary, performance, attendance, department
- `products` — inventory, pricing, category, stock levels
- `sales_transactions` — orders with channel, payment status, revenue
- `support_tickets` — customer support with SLA, priority, resolution
- `web_analytics` — sessions with device, referrer, conversion tracking
- `healthcare_records` — patient records with diagnosis, treatment, billing

Each table has 30+ columns and indexed fields for query performance.

---

## Key Engineering Patterns

**Stateful incremental loading** — `incremental_data_processor` uses Airflow XComs
to pass the last processed ID between runs, enabling safe daily/hourly re-runs without
creating duplicate records.

**Chunked processing** — `csv_processor` reads large files in 10,000-row batches via
`pd.read_csv(chunksize=10000)` to prevent memory exhaustion on large datasets.

**Connection management** — `PostgresHook('write_to_psql')` is used throughout,
referencing a named connection registered during `airflow-init`. Credentials never
appear in DAG source code.

**Retry and alerting** — all DAGs configure `retries`, `retry_delay`, and
`email_on_failure` in `default_args`. SMTP must be configured in Airflow settings
to activate email alerts.

---

## Author

**Blessing Asare**  
MSc Digital Health — Technische Hochschule Deggendorf  
GitHub: [PasBless1](https://github.com/PasBless1) | Email: blessingasare29@gmail.com
