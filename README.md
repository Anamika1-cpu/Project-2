# Data Engineering Assignment 2

## Delta Lake + Spark + ScyllaDB + Airflow (Dockerized Pipeline)

---

## 📌 Project Overview

This project implements a fully containerized modern data engineering pipeline using:

- Apache Spark 3.5.0  
- Delta Lake 3.2.0  
- ScyllaDB  
- Apache Airflow 2.8.1  
- Docker Compose  

The pipeline performs:

1. Synthetic transaction data generation  
2. Storage in Delta Lake (with ACID & versioning)  
3. Data cleaning and transformation using Spark  
4. Aggregation of daily customer totals  
5. Loading aggregated results into ScyllaDB  
6. Workflow orchestration using Airflow  

---

## 🏗 Architecture

```
[Data Generation]
        ↓
[Delta Lake (ACID + Versioning)]
        ↓
[Spark ETL Processing]
        ↓
[Aggregated Parquet Output]
        ↓
[ScyllaDB Storage]
        ↑
[Airflow Orchestration]
```

---

## 📂 Project Structure

```
ASSIGNMENT2/
│
├── docker-compose.yml
├── Dockerfile
├── requirements.txt
│
├── airflow/
│   └── dags/
│       └── etl_pipeline.py
│
├── data/
│   └── delta-lake/
│
├── scripts/
│   ├── generate_data.py
│   └── load_to_scylla.py
│
├── spark/
│   └── jobs/
│       └── spark_etl.py
│
└── scylla/
    └── init.cql
```

---

## 🚀 Setup Instructions

### 1️⃣ Clone Repository

```bash
git clone <your_repo_url>
cd ASSIGNMENT2
```

### 2️⃣ Build & Start Services

```bash
docker-compose build --no-cache
docker-compose up -d
```

Check running containers:

```bash
docker ps
```

---

## 🧪 Pipeline Execution (Manual Testing)

### Step 1: Generate Sample Data

```bash
docker exec -it <airflow_container> bash
python /opt/airflow/scripts/generate_data.py
```

This creates:
- customer_transactions.csv

### Step 2: Run Spark ETL (with Delta Support)

```bash
docker exec -it <spark_container> bash

spark-submit \
  --packages io.delta:delta-spark_2.12:3.2.0 \
  --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension \
  --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog \
  /home/jovyan/jobs/spark_etl.py
```

This performs:
- Deduplication (transaction_id)
- Filtering invalid amounts (amount > 0)
- Extracting transaction_date
- Aggregating daily totals per customer
- Writing results to Delta Lake
- Writing aggregated parquet output

### Step 3: Load Data into ScyllaDB

```bash
docker exec -it <airflow_container> bash
python /opt/airflow/scripts/load_to_scylla.py
```

### Step 4: Verify Data in Scylla

```bash
docker exec -it <scylla_container> cqlsh
USE customer_keyspace;
SELECT * FROM daily_customer_totals LIMIT 5;
```

---

## 🔎 Delta Lake Versioning Demo

Inside Spark container:

```bash
spark-sql \
  --packages io.delta:delta-spark_2.12:3.2.0 \
  --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension \
  --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog
```

Then run:

```sql
DESCRIBE HISTORY delta.`/home/jovyan/delta-lake/customer_transactions`;
```

This demonstrates Delta Lake versioning and ACID transactions.

---

## 📊 Data Quality Handling

The Spark ETL job implements:

- Deduplication by transaction_id
- Filtering invalid transactions (amount <= 0)
- Extracting transaction_date from timestamp
- Aggregation: SUM(amount) per customer_id per day

---

## 🗄 ScyllaDB Schema

```sql
CREATE KEYSPACE IF NOT EXISTS customer_keyspace
WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};

CREATE TABLE IF NOT EXISTS daily_customer_totals (
    customer_id TEXT,
    transaction_date DATE,
    daily_total FLOAT,
    PRIMARY KEY (customer_id, transaction_date)
);
```

Design Choice:
- customer_id → Partition Key
- transaction_date → Clustering Key
- Optimized for daily lookups per customer.

---

## 🔁 Airflow Orchestration

The DAG performs:
- Data generation
- Spark ETL execution
- Load into ScyllaDB

Airflow UI:
- URL: http://localhost:8081
- Default credentials: admin / admin

---

## 🧠 Key Design Decisions

### Why Delta Lake?
- ACID transactions
- Time travel
- Schema enforcement
- Reliable batch storage

### Why Spark?
- Distributed data processing
- Efficient transformations
- Scalable aggregation

### Why ScyllaDB?
- High-performance NoSQL
- Horizontal scalability
- Optimized partition-based reads

### Why Docker?
- Reproducible environment
- Service isolation
- Clean dependency management

---

## ⚙️ Technologies Used

- Apache Spark 3.5.0
- Delta Lake 3.2.0
- ScyllaDB
- Apache Airflow 2.8.1
- Docker Compose
- Python (Pandas, Faker, Cassandra Driver)

---

## 🧩 Troubleshooting Notes

Common issues resolved during development:
- Delta version mismatch with Spark
- Missing Python dependencies in Airflow container
- Container file path isolation
- Shared volume configuration
- Scylla keyspace initialization