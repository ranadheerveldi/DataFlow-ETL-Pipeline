# DataFlow PostgreSQL Warehouse Setup Guide

DataFlow uses **two strictly separate PostgreSQL databases** on PostgreSQL 15+ (verified with native **PostgreSQL 18.4** on Windows 11):

1. **`dataflow_dw`** (owned by `dataflow_user`) — Analytics data warehouse (`customers`, `products`, `sales_transactions`, `staging_sales_transactions`, `pipeline_audit`).
2. **`airflow_db`** (owned by `airflow_user`) — Apache Airflow metadata database (configured independently in Phase 5).

---

## 1. Create Environment Configuration (`.env`)

Copy `.env.example` to `.env` (which is Git-ignored) and set strong, non-default passwords:

```powershell
Copy-Item .env.example .env
```

For native Windows PostgreSQL 18.4 on `localhost:5432`, ensure `.env` uses:

```dotenv
WAREHOUSE_DB_HOST=localhost
WAREHOUSE_DB_PORT=5432
WAREHOUSE_DB_NAME=dataflow_dw
WAREHOUSE_DB_USER=dataflow_user
WAREHOUSE_DB_PASSWORD=<your_strong_warehouse_password>
WAREHOUSE_DB_SCHEMA=public
```

*(Never commit `.env` or hardcode passwords in source code.)*

---

## 2. Provision Roles & Databases (Safe & Repeatable)

Run [`sql/setup_databases.sql`](../sql/setup_databases.sql) as your PostgreSQL superuser (`postgres`). Existing roles and databases are **never dropped or overwritten**:

```powershell
& "C:\Program Files\PostgreSQL\18\bin\psql.exe" `
  -h localhost -p 5432 -U postgres `
  -v warehouse_user=dataflow_user `
  -v warehouse_pw="<your_strong_warehouse_password>" `
  -v warehouse_db=dataflow_dw `
  -v airflow_user=airflow_user `
  -v airflow_pw="<your_strong_airflow_password>" `
  -v airflow_db=airflow_db `
  -f sql/setup_databases.sql
```

You will be prompted interactively by `psql` for the `postgres` superuser password.

---

## 3. Apply Warehouse Schema (`sql/schema.sql`)

Apply the schema cleanly as `dataflow_user` into `dataflow_dw`:

```powershell
& "C:\Program Files\PostgreSQL\18\bin\psql.exe" `
  -h localhost -p 5432 -U dataflow_user -d dataflow_dw `
  -f sql/schema.sql
```

Or via Python using the configured `.env`:

```powershell
python -c "from src.database.db_connection import WarehouseConnectionManager; m = WarehouseConnectionManager(); print(m.check_connection()); m.apply_schema()"
```

---

## 4. Verify Connection & Run Idempotent Load

```powershell
python -m src.loading.load --batch-id batch_20261126_103312_79de2169
```
