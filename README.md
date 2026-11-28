# DataFlow – End-to-End Data Engineering ETL Pipeline

An end-to-end data engineering project that extracts, transforms, validates, and loads retail transaction data into a PostgreSQL data warehouse. The pipeline is orchestrated using Apache Airflow and containerized with Docker.

## Project Overview

DataFlow automates the processing of retail transaction data through a structured ETL workflow. It includes data extraction, PySpark transformations, data quality validation, warehouse loading, SQL analytics, and a Power BI dashboard.

## Technology Stack

- **Programming:** Python, SQL
- **Data Processing:** Apache Spark, PySpark
- **Orchestration:** Apache Airflow
- **Database:** PostgreSQL
- **Containerization:** Docker, Docker Compose
- **Visualization:** Power BI
- **Testing:** Pytest

## Pipeline Workflow

1. Check source files.
2. Extract raw transaction data.
3. Transform data using PySpark.
4. Validate data quality.
5. Load validated data into PostgreSQL.
6. Generate pipeline execution statistics.

## Data Quality Results

Results from a successful pipeline execution:

| Metric | Result |
|---|---:|
| Source records | 541,909 |
| Processed records | 535,303 |
| Rejected records | 6,606 |
| Data quality checks passed | 15 |
| Data quality checks failed | 0 |
| Valid sales | 526,052 |
| Cancellation records | 9,251 |

Rejected records include duplicates and records failing validation rules.

## SQL Analytics

The project includes seven SQL analytics scripts covering:

- Business KPIs
- Monthly sales trends
- Country performance
- Top products
- Customer behaviour
- Cancellation and refund analysis
- Quantity and transaction trends

## Power BI Dashboard

The project includes a Power BI dashboard with four pages:

- Executive Summary
- Sales Performance
- Product Analysis
- Customer Analysis

The dashboard uses SQL queries, DAX measures, and Power Query transformations.

## Testing

The project includes automated tests for:

- Extraction
- Transformation
- Data validation
- Database loading
- Airflow DAG execution

## Project Structure

```text
DataFlow_ETL_Pipeline/
├── airflow/
│   └── dags/
├── config/
├── docker/
├── docs/
├── powerbi/
├── reports/
│   └── sample/
├── scripts/
├── sql/
│   └── analytics/
├── src/
│   ├── database/
│   ├── extraction/
│   ├── loading/
│   ├── transformation/
│   ├── utils/
│   └── validation/
├── tests/
├── .env.example
├── .gitignore
├── Dockerfile
├── docker-compose.yml
├── requirements.txt
└── requirements-airflow.txt
```

## Setup

1. Install Docker Desktop and ensure Docker Compose is available.
2. Clone this repository.
3. Create a local `.env` file using `.env.example` as a reference.
4. Replace all placeholder credentials with your own local values.
5. Start the services using Docker Compose.
6. Access the Airflow interface and trigger the ETL DAG.

Refer to the files in the `docs/` directory for detailed database and Airflow setup instructions.

## Project Status

The six-task Airflow ETL pipeline has completed a successful execution, with all 15 data quality checks passing.

## Author

**Ranadheer Veldi**

B.Tech – Data Science