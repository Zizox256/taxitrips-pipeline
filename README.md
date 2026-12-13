# Chicago Taxi Trips -- Data Engineering Pipeline
we worked on Q1 of 2023 to get 1,446,430M row
## 1. Project overview

This project implements an end-to-end data engineering pipeline for
Chicago taxi trip data. It uses a Dockerized environment to ingest raw
data, process it through a Medallion architecture, and publish
analytical datasets.

The pipeline is organized into three layers:

-   **Bronze:** stores the ingested source data in HDFS with its
    ingestion date.
-   **Silver:** applies schema handling, type casting, data quality
    checks, rejection handling, and deduplication.
-   **Gold:** produces aggregated datasets for analytical use.

Apache Airflow orchestrates the pipeline, while Apache Spark performs
distributed data processing.

## 2. Architecture

``` text
                 Chicago Taxi Trips source
                            |
                            v
                    extract_data.py
                            |
                            v
                 HDFS – BRONZE layer
              /data/bronze/taxi_trips/
                 ingestion_date=...
                            |
                            v
                 bronze_to_silver.py
                  (Apache Spark)
                    /         \
                   v           v
             Valid records   Rejected records
                   |           |
                   v           v
             HDFS – SILVER   HDFS – QUARANTINE
             /data/silver/   /quarantine/silver/
                   |
                   v
                 gold_transform.py
                  (Apache Spark)
                   |
                   v
                 HDFS – GOLD
             /data/gold/taxi_trips/
                   |
                   v
            Analytical datasets

        Apache Airflow orchestrates the steps
        Docker Compose runs the services
```

## 3. Technology stack

  Component                Technology
  ------------------------ -----------------------------------------------------
  Containerization         Docker and Docker Compose
  Workflow orchestration   Apache Airflow 3.4.0
  Distributed processing   Apache Spark / PySpark 4.0.1
  Distributed storage      Apache Hadoop HDFS 3.4.2
  Programming language     Python 3.12
  Java runtime             OpenJDK 21
  Data format              CSV for raw ingestion, Parquet for processed layers

The Airflow image is based on `apache/airflow:3.4.0-python3.12`,
extended with Java and PySpark.

## 4. Repository structure

The repository is organized as follows (some local runtime directories
may be created automatically):

``` text
artefact_test/
├── docker-compose.yaml
├── Dockerfile
├── requirements.txt
├── .env
├── README.md
├── airflow/
│   ├── dags/
│   ├── logs/
│   └── plugins/
├── config/
├── hadoop/
│   ├── conf/
│   │   ├── core-site.xml
│   │   └── hdfs-site.xml
│   ├── namenode/
│   └── datanode/
├── hive/
│   └── conf/
└── scripts/
    ├── extract_data.py
    ├── bronze_to_silver.py
    └── gold_transform.py
```

The Bronze, Silver, Gold, and quarantine datasets are stored in HDFS,
not in the repository's local configuration folders.

## 5. Prerequisites

Install the following before starting:

-   Docker Desktop
-   Docker Compose (included with current Docker Desktop versions)
-   Git
-   A GitHub account

On Windows, run the commands below from PowerShell, inside the project
directory.

Check Docker:

``` powershell
docker --version
docker compose version
```

## 6. Configuration

### Environment variables

The project uses a .env file to store environment-specific configuration and sensitive values.

1. Generate a secure JWT secret

Run the following command in PowerShell (Python must be installed):

python -c "import secrets; print(secrets.token_urlsafe(32))"

2. Create the .env file

Create a .env file in the project root and add the generated secret:

AIRFLOW__API_AUTH__JWT_SECRET=your_generated_secret

3. Configure Docker Compose

Ensure that AIRFLOW__API_AUTH__JWT_SECRET is passed to both the Airflow API Server and Scheduler containers through their environment configuration.

Both services must use the same secret for JWT authentication.

4. Protect sensitive configuration

Do not commit real passwords, tokens, or other secrets to GitHub. Keep .env local and excluded through .gitignore.

A sanitized .env.example containing variable names and placeholder values can be provided for reference.

### Build the Airflow image

The custom image installs Java 21 and the PySpark dependency.

``` powershell
docker compose build
```

The PySpark dependency is pinned in `requirements.txt`:

``` text
pyspark==4.0.1
```

## 7. Start the platform

From the root of the repository:

``` powershell
docker compose config
docker compose up -d --build
docker compose ps
```

If a service does not start, inspect its logs:

``` powershell
docker compose logs namenode
docker compose logs datanode
docker compose logs airflow-api-server
```

### First-time HDFS initialization

Only format the NameNode when initializing a brand-new HDFS storage
volume with no data to preserve.

``` powershell
docker compose run --rm --no-deps --entrypoint hdfs namenode namenode -format
```

Do not run the format command again after HDFS has been initialized and
data has been stored.

Start or restart the Hadoop services:

``` powershell
docker compose up -d namenode datanode
```

Check HDFS availability:

``` powershell
docker compose exec namenode hdfs dfsadmin -report
```

## 8. Run the pipeline

The pipeline can be executed through the Airflow DAG or by running the
individual scripts for testing.

### Option A -- Run through Airflow

1.  Make sure the Docker Compose services are running.
2.  Open the Airflow interface at <http://localhost:8080>.
3.  Sign in using the credentials configured for the local Airflow
    environment.
4.  Locate the DAG named `chicago_taxi_pipeline`.
5.  Enable the DAG if it is paused, then trigger a run.
6.  Follow the task logs to check extraction, Silver processing, and
    Gold processing.

The DAG task sequence is:

``` text
extract_data.py
      |
      v
bronze_to_silver.py --run_date {{ ds }}
      |
      v
gold_transform.py
```

### Option B -- Run each layer manually

Run these commands from PowerShell.

**Step 1: Extract data into Bronze**

``` powershell
docker compose exec airflow-api-server python /opt/airflow/scripts/extract_data.py
```

The extraction step writes the raw input to the Bronze HDFS area,
organized by ingestion date.

**Step 2: Process Bronze into Silver**

Replace the date below with the ingestion date of the Bronze data:

``` powershell
docker compose exec airflow-api-server python /opt/airflow/scripts/bronze_to_silver.py --run_date 2026-12-13
```

Silver processing includes:

-   Reading the corresponding Bronze ingestion partition.
-   Casting source columns to their expected data types.
-   Checking required fields and invalid values.
-   Validating trip timestamps and non-negative measures.
-   Sending rejected records and their rejection reasons to quarantine.
-   Removing duplicate trip identifiers.
-   Adding useful date/time attributes such as trip date, hour, and day
    of week (when enabled in the Silver transformation).
-   Writing valid records to Parquet in HDFS.

**Step 3: Build Gold analytical datasets**

``` powershell
docker compose exec airflow-api-server python /opt/airflow/scripts/gold_transform.py
```

The Gold job reads Silver data and creates aggregated datasets for
analysis. The current implementation is intended to produce datasets
such as:

-   `daily_trips`
-   `daily_by_company`
-   `daily_by_pickup_area`
-   `daily_by_payment_type`
-   `demand_by_weekday_hour`

Check the Gold script for the exact output names in the committed
version.

## 9. HDFS data locations

  Layer        HDFS location
  ------------ ------------------------------------------------------
  Bronze       `/data/bronze/taxi_trips/ingestion_date=YYYY-MM-DD/`
  Silver       `/data/silver/taxi_trips/`
  Gold         `/data/gold/taxi_trips/`
  Quarantine   `/quarantine/silver/taxi_trips/`

The Spark containers access HDFS using:

``` text
hdfs://namenode:9000
```

## 10. Verify the results

### List Bronze data

``` powershell
docker compose exec namenode hdfs dfs -ls -R /data/bronze/taxi_trips
```

### List Silver data

``` powershell
docker compose exec namenode hdfs dfs -ls -R /data/silver/taxi_trips
```

### List Gold datasets

``` powershell
docker compose exec namenode hdfs dfs -ls -R /data/gold/taxi_trips
```

### List quarantined data

``` powershell
docker compose exec namenode hdfs dfs -ls -R /quarantine/silver/taxi_trips
```

## 11. Technical choices and trade-offs

### Docker Compose

Docker Compose provides a reproducible local environment and allows the
processing, orchestration, and storage services to run together.

### HDFS

HDFS provides distributed storage for the pipeline's data layers. The
NameNode manages filesystem metadata, while the DataNode stores the data
blocks. The local setup uses a replication factor of 1, which is
appropriate for a single-node development/test environment but is not
fault tolerant.

### Apache Spark

Spark is used for distributed transformations and aggregations. PySpark
keeps the processing logic in Python while leveraging Spark's execution
engine.

### Medallion architecture

Separating Bronze, Silver, and Gold makes the pipeline easier to
understand and maintain:

-   Bronze preserves the ingested source data.
-   Silver provides validated and standardized records.
-   Gold contains business-oriented aggregations.

### Quarantine

Invalid records are separated from valid data instead of being silently
discarded. Rejection reasons make data quality issues easier to inspect
and troubleshoot.

### Parquet

Parquet is used for processed datasets because it is a columnar format
suited to analytical workloads and typically more efficient to query
than raw CSV.

## 12. Current limitations and technical trade-offs

Given the available development time, some components were kept intentionally simple:

- **Data exploration and SQL access:** Processed datasets are currently stored as Parquet files directly in HDFS. Hive was not configured within the available timeframe. As a result, the project does not yet provide a Hive Metastore, external or managed tables, or a SQL interface for easily exploring the data.
- **Gold layer optimization:** Gold datasets are currently generated as Parquet files. Integrating Hive with materialized views would provide a more structured analytical layer, simplify SQL-based access, and enable precomputed aggregations for frequently used analytical queries.
- **Platform scalability:** The current implementation uses individual processing scripts. A metadata-driven execution engine would make it possible to define and launch new workflows through configuration rather than implementing each pipeline independently.

These are implementation trade-offs resulting from the project's time constraints rather than fundamental limitations of the chosen technologies.
## 13. Further improvements

With more time, the platform could be extended with:

-   Metadata-driven pipeline engine: Design a configurable execution engine driven by metadata to define ingestion sources, transformations, validation rules, dependencies, and execution parameters. This would simplify the creation, deployment, and maintenance of new workflows while reducing duplicated code.
-   Advanced monitoring and observability: Extend the platform with centralized monitoring, execution metrics, data volume tracking, processing duration, failure detection, alerting, and pipeline-level dashboards.
-   Automated testing: Implement unit and integration tests for transformations, data quality rules, and end-to-end pipeline execution.
-   Incremental and idempotent processing: Introduce robust handling of incremental loads, retries, and reruns to ensure consistent results.
-   Production-grade infrastructure: Introduce HDFS high availability, data replication, and fault-tolerant configurations.
-   CI/CD automation: Automate code validation, testing, and deployment through a CI/CD pipeline.

## 14. Stop the environment

Stop the services while preserving named Docker volumes:

``` powershell
docker compose down
```

To remove the containers and named volumes as well (this deletes the
local HDFS data stored in those volumes):

``` powershell
docker compose down -v
```

Use the second command only when you intentionally want to remove the
persisted local data.

## 15. Notes

-   The commands assume the Compose service names used in this project,
    including `airflow-api-server`, `namenode`, and `datanode`.
-   The example Silver command uses `2026-12-13`; replace it with the
    actual Bronze ingestion date.
-   The exact Gold dataset names depend on the final version of
    `gold_transform.py`.
-   Before publishing, verify that the repository contains the final DAG
    and scripts, and remove local data, logs, credentials, and generated
    files that should not be shared.
