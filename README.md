# MachineGuard 2.0
## Industrial Data Engineering & Predictive Maintenance Platform

MachineGuard 2.0 is an end-to-end Data Engineering portfolio project that demonstrates batch data processing, data quality validation, real-time event streaming, data warehousing, workflow orchestration, and analytics.

The platform processes industrial machine sensor data from the UCI AI4I 2020 Predictive Maintenance dataset and simulated streaming events.

## Project Highlights

- **Batch ETL:** PySpark-based Bronze, Silver and Gold data processing.
- **Data Quality:** Schema validation, duplicate handling, null checks and invalid-record quarantine.
- **Data Warehouse:** MySQL integration with analytical tables and SQL views.
- **Real-Time Streaming:** Kafka-based sensor event production and consumption.
- **Workflow Orchestration:** Apache Airflow DAG with nine pipeline tasks.
- **Analytics Dashboard:** Streamlit dashboard for batch and streaming insights.
- **Automated Testing:** Pytest checks for data layers and MySQL integration.

## Architecture

```text
              UCI AI4I 2020 Dataset
                       |
                       v
                Raw CSV Ingestion
                       |
                       v
              BRONZE - Raw Parquet
                       |
                       v
            SILVER - Cleaned Parquet
                       |
                       v
             GOLD - Aggregated Parquet
                       |
              +--------+--------+
              |                 |
              v                 v
        MySQL Warehouse    Analytics Dashboard
              |
              v
        SQL Analytics Views


       REAL-TIME STREAMING PIPELINE

       Sensor Event Producer
                |
                v
              Kafka
                |
                v
        Python Event Consumer
                |
                v
             MySQL
                |
                v
        Streaming Analytics


       ORCHESTRATION

       Apache Airflow
              |
              v
       Batch ETL Workflow
```

## Technology Stack

| Component | Technology |
|---|---|
| Programming | Python |
| Data Processing | Apache Spark / PySpark |
| Storage Format | Apache Parquet |
| Database | MySQL 8.4 |
| Streaming | Apache Kafka |
| Orchestration | Apache Airflow 2.10.5 |
| Dashboard | Streamlit |
| Testing | Pytest |
| Containerization | Docker |
| Data Analysis | Pandas, NumPy |
| Database Connectivity | SQLAlchemy, PyMySQL |

## Data Engineering Workflow

### 1. Bronze Layer – Raw Ingestion

- Reads the original AI4I 2020 CSV dataset.
- Adds ingestion timestamp and source-file metadata.
- Stores the ingested data in Parquet format.

### 2. Silver Layer – Data Cleaning

- Standardizes column names.
- Validates machine types and sensor measurements.
- Checks null values and binary failure labels.
- Removes duplicate records.
- Separates invalid records into a quarantine location.
- Stores validated data in Parquet format.

### 3. Gold Layer – Business Analytics

Creates analytical datasets:

- `failure_by_type`: Machine counts, failures and failure rates by machine type.
- `failure_mode_summary`: Aggregated machine failure-mode statistics.

### 4. MySQL Data Warehouse

Loads cleaned Silver data into MySQL.

Main tables:

- `machines`
- `machine_sensor_events`

Analytical views:

- `machine_failure_summary`
- `streaming_machine_summary`

### 5. Kafka Streaming Pipeline

- Generates simulated industrial sensor events.
- Publishes JSON events to the Kafka topic `machine-sensor-events`.
- Consumes events using Python.
- Stores consumed events in MySQL.
- Uses manual Kafka offset commits after successful database insertion.

### 6. Apache Airflow Orchestration

The Airflow DAG `machineguard20_batch_pipeline` orchestrates nine tasks:

1. Bronze ingestion
2. Bronze verification
3. Silver transformation
4. Silver verification
5. Gold aggregation
6. Gold verification
7. Silver export for MySQL
8. MySQL loading
9. MySQL load verification

### 7. Streamlit Dashboard

The dashboard provides:

- Total machine and failure metrics.
- Machine failure rates.
- Bronze, Silver and Gold record counts.
- Failure-mode analysis.
- Kafka streaming event statistics.
- Recent streaming records.
- MySQL warehouse information.
- Access to the Airflow web interface.

## Project Structure

```text
MachineGuard 2.0/
│
├── app.py
├── app_ml_legacy_backup.py
├── download_data.py
├── requirements.txt
├── pytest.ini
├── README.md
├── .gitignore
├── .env
│
├── airflow/
│   ├── dags/
│   │   └── machineguard20_batch_pipeline.py
│   ├── Dockerfile
│   └── docker-compose.yml
│
├── kafka/
│   └── docker-compose.yml
│
├── aws/
│   └── s3_upload.py
│
├── data/
│   ├── raw/
│   ├── bronze/
│   ├── silver/
│   ├── gold/
│   ├── quarantine/
│   └── staging/
│
├── database/
│   └── sql/
│       ├── 01_create_tables.sql
│       ├── 02_create_analytics_view.sql
│       ├── 03_create_streaming_table.sql
│       └── 04_create_streaming_analytics_view.sql
│
├── ingestion/
│   └── streaming/
│       ├── machine_producer.py
│       └── machine_consumer.py
│
├── src/
│   ├── train.py
│   ├── bronze_ingestion.py
│   ├── verify_bronze.py
│   ├── silver_transformation.py
│   ├── verify_silver.py
│   ├── gold_aggregation.py
│   ├── verify_gold.py
│   ├── test_mysql_connection.py
│   ├── export_silver_for_mysql.py
│   └── load_silver_to_mysql.py
│
├── notebooks/
│   └── 01_machineguard_eda.ipynb
│
└── tests/
    ├── test_pipeline_outputs.py
    └── test_mysql_integration.py
```

## Installation and Setup

### Prerequisites

- Windows 10/11
- Anaconda or Miniconda
- Python 3.11
- Docker Desktop
- MySQL 8.4
- Apache Airflow (provided through Docker)
- Apache Kafka (provided through Docker)

### 1. Clone the Repository

```bash
git clone https://github.com/Toxic-17/MachineGuard-2.0.git
cd "MachineGuard 2.0"
```

Replace the repository URL with the final GitHub repository URL if the repository name changes.

### 2. Create the Python Environment

```bash
conda create -n machineguard20 python=3.11 -y
conda activate machineguard20
pip install -r requirements.txt
```

### 3. Configure Environment Variables

Create a `.env` file in the project root.

Configure your local MySQL connection:

```env
MYSQL_HOST=127.0.0.1
MYSQL_PORT=3307
MYSQL_DATABASE=machineguard20
MYSQL_USER=machineguard_app
MYSQL_PASSWORD=your_mysql_password
```

Use your own local database credentials. Never commit `.env` or database passwords to GitHub.

### 4. Start the Infrastructure

Start Docker Desktop.

Start the existing MySQL container and Kafka services.

Start Airflow:

```bash
docker compose --env-file .env -f airflow/docker-compose.yml up -d
```

Start Kafka using its Docker Compose configuration:

```bash
docker compose -f kafka/docker-compose.yml up -d
```

### 5. Run the Streamlit Dashboard

From the project root:

```bash
streamlit run app.py
```

Dashboard: `http://localhost:8501`

Airflow: `http://localhost:8080`

### 6. Run Automated Tests

```bash
pytest -v
```

Tests cover:

- Bronze dataset validation.
- Silver data quality.
- Gold aggregation reconciliation.
- Failure-mode summary.
- MySQL batch data.
- MySQL analytical views.
- Streaming table availability.

## Data Source

**UCI AI4I 2020 Predictive Maintenance Dataset**

Dataset: https://archive.ics.uci.edu/dataset/601/ai4i+2020+predictive+maintenance+dataset

The dataset contains 10,000 synthetic industrial machine records.

It includes machine types, air temperature, process temperature, rotational speed, torque, tool wear and machine failure labels.

Streaming records in this project are simulated events rather than live industrial sensor feeds.

## Engineering Design Decisions

- Parquet is used for efficient analytical storage.
- Bronze, Silver and Gold layers separate ingestion, cleaning and analytics.
- Airflow manages batch pipeline dependencies.
- Kafka handles independent streaming events.
- MySQL stores structured batch and streaming records.
- SQL views provide reusable analytical queries.
- Docker provides isolated infrastructure services.

**Cloud storage:** AWS S3 integration was considered but excluded from the current implementation. The project currently uses local Parquet storage and MySQL.

## Limitations

- Streaming sensor events are simulated.
- The AI4I 2020 dataset is synthetic.
- The dashboard is intended for demonstration and analytics.
- This is a local development and portfolio project, not a production industrial monitoring system.

## Author

**Yash Singh Tomar**

- GitHub: https://github.com/Toxic-17
- LinkedIn: https://linkedin.com/in/yash-singh-tomar-764876259/
- Portfolio: https://toxic-17.github.io/Portfolio/

---

*MachineGuard 2.0 - Building an end-to-end Data Engineering pipeline for industrial machine analytics.*
