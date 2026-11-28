# DataFlow Docker Compose & Apache Airflow Setup Guide

DataFlow orchestrates its batch ETL pipeline via **Apache Airflow 2.9.3** (`LocalExecutor`, **Python 3.11**, **OpenJDK 17**, **embedded PySpark 3.5.3**) running in Docker Compose and connecting to the **native Windows PostgreSQL 18.4** server (`airflow_db` + `dataflow_dw`).

---

## 1. Architecture & Dependency Compatibility

- **`Dockerfile`**: Builds on `apache/airflow:2.9.3-python3.11` with `openjdk-17-jre-headless` and `requirements-airflow.txt`.
- **Constraints Isolation**: `requirements-airflow.txt` installs `pandas==2.1.4`, `pyarrow==16.1.0`, `openpyxl==3.1.5`, and `python-dotenv==1.0.1` using the official Airflow 2.9.3 Python 3.11 constraints (`SQLAlchemy 1.4.x` preserved), followed by `pyspark==3.5.3`. `pytest` is intentionally omitted from the production image.
- **Resource Limits** (tuned for ~7.42 GiB Docker Desktop RAM):
  - `airflow-init`: `768m` / `1.0 CPU` (exits after DB migration & idempotent admin creation)
  - `airflow-webserver`: `1280m` / `1.0 CPU` (bound to `127.0.0.1:8080`, 2 Gunicorn workers)
  - `airflow-scheduler`: `3584m` / `3.0 CPUs` (`LocalExecutor`, 1 concurrent ETL task, `SPARK_MASTER=local[2]`, `SPARK_DRIVER_MEMORY=1536m`, `SPARK_SHUFFLE_PARTITIONS=4`)

---

## 2. Host PostgreSQL Network Access (Least-Privilege)

Docker containers route to the Windows host using `host.docker.internal:5432`.

- If Docker Desktop's built-in proxy routes traffic via `127.0.0.1`, existing loopback `pg_hba.conf` rules suffice.
- If traffic arrives over the WSL2 Hyper-V virtual switch (e.g., `172.19.240.0/20`), add **only** database- and role-specific `scram-sha-256` entries for the exact observed CIDR in `C:\Program Files\PostgreSQL\18\data\pg_hba.conf` (never `0.0.0.0/0` or `trust`), then run `SELECT pg_reload_conf();`.

---

## 3. Build, Start & Verify Commands

```powershell
cd D:\LPU\data_engineering_projects\DataFlow_ETL_Pipeline

# 1. Validate compose config
docker compose config

# 2. Build custom Airflow + PySpark image
docker compose build

# 3. Initialize Airflow DB + admin user, then start webserver & scheduler
docker compose up -d

# 4. Check container status & memory usage
docker compose ps
docker stats --no-stream
```

- **Airflow UI (localhost only)**: `http://127.0.0.1:8080`
- **DAG ID**: `dataflow_sales_etl_pipeline` (`schedule=None`, manual trigger only)

---

## 4. Future Incremental Ingestion & Scheduling

Currently `schedule=None` prevents redundant daily reprocessing of the static UCI Online Retail archive. To evolve into daily incremental batch ingestion:
1. Land daily source files into date-partitioned paths (`data/raw/YYYY/MM/DD/*.csv`).
2. Add an `ingestion_watermarks` / processed-file checksum table in `dataflow_dw` so `extract_raw_files` processes only unseen files.
3. Update `schedule="0 2 * * *"` and add an upstream `FileSensor` for the active `data_interval_end` partition while keeping staging + upsert idempotency intact.
