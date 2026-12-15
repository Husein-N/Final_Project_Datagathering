# Crypto Price Data Pipeline  
**Streaming + Batch Data Processing Project**

## 📌 Project Overview

This project demonstrates a **complete data pipeline** for collecting, cleaning, storing, and analyzing **frequently updating real-world data**.  
The pipeline combines **pseudo-streaming ingestion** with **hourly and daily batch processing**, orchestrated with three **Apache Airflow DAGs**.

The data source is the **CryptoCompare API**, which provides real-time cryptocurrency market data. The system uses **Kafka** for streaming ingestion and **SQLite** for persistent storage and analytics.

---

## 🎯 Project Goal

The main goal is to demonstrate the ability to:

- Collect real-world, frequently updating data  
- Stream raw data using Kafka  
- Clean and validate data in batch jobs  
- Store cleaned data in a relational database  
- Perform daily analytics and aggregations  
- Orchestrate the pipeline with Apache Airflow  

---

## 🔌 Data Source (API)

**API Used:** CryptoCompare  
**Endpoint:** `/data/pricemultifull`

### Why CryptoCompare?
- Returns **real market data**  
- Updates every **minute**  
- Stable and well-documented  
- Provides structured **JSON**  
- Suitable for streaming and analytics  
- Not used in SIS-1 or practice classes  

**Tracked assets:**
- BTC  
- ETH  
- BNB  

Currency: USD

---

## 🏗 Architecture Overview

The pipeline consists of **three jobs**, each corresponding to an Airflow DAG.

```
CryptoCompare API
        ↓
Job 1: Continuous Ingestion (Kafka Producer)
        ↓
Kafka Topic: raw_crypto_prices
        ↓
Job 2: Hourly Cleaning & Storage
        ↓
SQLite Database (events table)
        ↓
Job 3: Daily Analytics
        ↓
SQLite Database (daily_summary table)
```

---

## ⚙️ Job Descriptions

### 🔹 Job 1 – Continuous Ingestion (Pseudo-Streaming)

**File:** `src/job1_producer.py` (run by Airflow every minute)  
**Standalone version:** `src/job1.py` (runs continuously without Airflow)  
**DAG:** `airflow/dags/job1_dag.py`  

**Responsibilities:**
- Fetches cryptocurrency prices from the API every 60 seconds  
- Builds clean JSON messages  
- Sends raw messages to a Kafka topic  

**Kafka Topic:** `raw_crypto_prices`

**Message schema:**
```json
{
  "symbol": "BTC",
  "price_usd": 43000.5,
  "volume_hour": 1234.5,
  "volume_day": 98765.3,
  "market": "Coinbase",
  "last_update": 1700000000,
  "ingestion_time_utc": "2025-12-19T12:00:00Z",
  "ingestion_time_local": "2025-12-19T17:00:00"
}
```

---

### 🔹 Job 2 – Hourly Cleaning & Storage (Batch)

**File:** `src/job2_cleaner.py`  
**DAG:** `airflow/dags/job2_dag.py`  
**Schedule:** `@hourly`

**Responsibilities:**
- Reads messages from Kafka  
- Cleans and validates data  
- Writes cleaned records into SQLite  

**Cleaning rules:**
- Convert numeric fields to proper types  
- Drop rows with missing or invalid prices  
- Filter out non-positive prices  
- Normalize string fields  
- Convert timestamps to datetime  
- Remove duplicate records  

**Output table:** `events`

---

### 🔹 Job 3 – Daily Analytics (Batch)

**File:** `src/job3_analytics.py`  
**DAG:** `airflow/dags/job3_dag.py`  
**Schedule:** `@daily`

**Responsibilities:**
- Reads cleaned data from SQLite  
- Groups data by asset and market  
- Computes daily aggregated metrics  
- Stores results in a summary table  

**Computed metrics:**
- Minimum price  
- Maximum price  
- Average price  
- Number of events per day  

**Output table:** `daily_summary`

---

## 🗄 Database Schema

### `events` table

| Column | Type | Description |
|------|----|------------|
| symbol | TEXT | Cryptocurrency symbol |
| price_usd | REAL | Price in USD |
| volume_hour | REAL | Hourly volume |
| volume_day | REAL | Daily volume |
| market | TEXT | Exchange / market |
| last_update | DATETIME | API update time |
| ingestion_time_utc | DATETIME | UTC ingestion time |
| ingestion_time_local | DATETIME | Local ingestion time |

---

### `daily_summary` table

| Column | Type | Description |
|------|----|------------|
| summary_date | TEXT | Date (YYYY-MM-DD) |
| asset | TEXT | Cryptocurrency symbol |
| currency | TEXT | Market / exchange |
| min_price | REAL | Minimum daily price |
| max_price | REAL | Maximum daily price |
| avg_price | REAL | Average daily price |
| count | INTEGER | Number of records |

**Primary key:** `(summary_date, asset, currency)`

---

## 📁 Project Structure

```
project/
│ README.md
│ requirements.txt
├─ src/
│   ├─ job1.py
│   ├─ job1_producer.py
│   ├─ job2_cleaner.py
│   └─ job3_analytics.py
├─ data/
│   └─ app.db
└─ airflow/
    └─ dags/
        ├─ job1_dag.py
        ├─ job2_dag.py
        └─ job3_dag.py
```

---

## ▶️ How to Run (Local)

### 1️⃣ Start Kafka
```bash
bin/kafka-server-start.sh config/server.properties
```

### 2️⃣ Run producer
```bash
python src/job1.py
```

### 3️⃣ Run cleaner
```bash
python src/job2_cleaner.py
```

### 4️⃣ Run daily analytics
```bash
python src/job3_analytics.py --ds YYYY-MM-DD
```

---

## 🧪 Expected Results

- Kafka receives continuous crypto price updates  
- Cleaned records appear in `events` table  
- Aggregated daily metrics appear in `daily_summary`  
- Jobs can be safely re-run (idempotent design)  

---

## ✅ Conclusion

This project implements a **realistic data engineering pipeline** using:
- Kafka for streaming ingestion  
- Batch processing for cleaning and analytics  
- SQLite for persistent storage  
- Apache Airflow DAGs for scheduling  

It fully satisfies the course requirements for **streaming + batch data processing** using real-world data.
