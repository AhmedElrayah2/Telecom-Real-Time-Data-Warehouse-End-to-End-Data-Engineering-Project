<div align="center">

# 📡 Telecom Real-Time Data Warehouse

### End-to-End Data Engineering Project — Lambda Architecture (Batch + Streaming)

<p>
  <img src="https://img.shields.io/badge/Hadoop-66CCFF?style=for-the-badge&logo=apachehadoop&logoColor=black" />
  <img src="https://img.shields.io/badge/Apache_Kafka-231F20?style=for-the-badge&logo=apachekafka&logoColor=white" />
  <img src="https://img.shields.io/badge/Apache_Spark-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white" />
  <img src="https://img.shields.io/badge/Snowflake-29B5E8?style=for-the-badge&logo=snowflake&logoColor=white" />
  <img src="https://img.shields.io/badge/Power_BI-F2C811?style=for-the-badge&logo=powerbi&logoColor=black" />
  <img src="https://img.shields.io/badge/Python-3776AB?style=for-the-badge&logo=python&logoColor=white" />
</p>

**A production-grade pipeline that ingests live telecom CDRs, processes them in real-time with Spark, stores them in a Star Schema Warehouse on Snowflake, and exposes insights to Power BI.**

</div>

---

## 📖 Table of Contents

- [Overview](#-project-overview)
- [Architecture](#-architecture)
- [Batch vs Streaming](#-batch-vs-real-time)
- [Repository Structure](#-repository-structure)
- [Tech Stack](#-technology-stack)
- [Getting Started](#-how-to-run)
- [Data Quality](#-data-quality--6-dimensions)
- [Star Schema Model](#-star-schema-model)
- [Incremental Load](#-incremental-load-idempotency)
- [Security](#-security)
- [Challenges & Solutions](#-challenges--solutions)
- [Analytics Layer](#-power-bi--analytics-layer)
- [Author](#-author)

---

## 🎯 Project Overview

This project simulates a **Telecom company** generating Call Detail Records (CDRs) from network towers in real time. It follows the **Lambda Architecture** to combine:

- **🟦 Batch pipeline** → Builds and maintains slowly changing dimensions (`DIM_*`)
- **🟥 Real-Time streaming pipeline** → Processes live CDRs from Kafka into a Fact table

> **Final output:** A **Star Schema Data Warehouse** in Snowflake, modeled in Power BI for analytical consumption.

---

## 🏗️ Architecture

### End-to-End Data Flow

```mermaid
flowchart LR
    subgraph BATCH["🟦 Batch Path (Dimensions)"]
        HDFS[("HDFS / CRM\nCSV Files")]
        SPARKB["Spark Batch\netl_dim_process.py"]
        STGDIM[("STG_DIM_*\nSnowflake")]
        DIM[("DIM_*\nStar Schema")]
        HDFS --> SPARKB --> STGDIM --> DIM
    end

    subgraph STREAM["🟥 Real-Time Path (Facts)"]
        PROD["Producer\ntelecom_producer.py"]
        KAFKA[("Kafka\ncdr_topic")]
        SPARKS["Spark Structured Streaming\ntransform_cdr_data.py"]
        STGTAB[("STG_TABLE\nSnowflake")]
        FACT[("FACT_TABLE_CDR\nSnowflake")]
        PROD --> KAFKA --> SPARKS --> STGTAB
    end

    subgraph QUALITY["🧪 Data Quality"]
        BAD[("BAD_RECORDS")]
        AUDIT[("AUDIT_LOG")]
    end

    DIM -.->|Broadcast Join| SPARKS
    SPARKS -->|Invalid Rows| BAD
    STGTAB -->|MERGE Task| FACT
    FACT --> AUDIT

    FACT --> PBI["📊 Power BI\nStar Schema Dashboard"]
```

### Component Responsibilities

| Component | Role |
|-----------|------|
| **HDFS** | Stores raw CRM dimension exports (CSV) |
| **Kafka** | Central nervous system for live CDR events |
| **Spark Batch** | Cleans & loads dimension data (`STG_DIM` → `DIM`) |
| **Spark Streaming** | Processes live CDRs, applies 12 quality rules, joins with dimensions |
| **Snowflake** | Star Schema warehouse + Tasks for MERGE |
| **Power BI** | Star Schema dashboards for business insights |

---

## 🔀 Batch vs Real-Time

The pipeline is **intentionally split** because dimensions and facts have fundamentally different characteristics.

<div align="center">

| Aspect | 🟦 **Dimensions → Batch** | 🟥 **Facts → Real-Time** |
|:------:|:--------------------------:|:-------------------------:|
| **Source** | HDFS (CSV from CRM) | Kafka (`cdr_topic`) |
| **Nature** | Slowly changing reference | High-volume event stream |
| **Processing** | Spark Batch | Spark Structured Streaming |
| **Trigger** | Scheduled (nightly) | Continuous (every 30s) |
| **Write** | `overwrite` → `MERGE` | `append` → `MERGE` |
| **Keys** | `AUTOINCREMENT` | Surrogate Keys via `broadcast()` |
| **Latency** | Minutes to hours | **Seconds** |

</div>

> ### 💡 Why this separation?
> - 📌 **Dimensions** change rarely → **Batch** is cheaper and simpler.
> - 🚀 **Facts** arrive continuously → **Streaming** is mandatory.
> - ⚡ Joining happens in **Streaming** using `broadcast()` — dimensions are small, so they stay in memory → **no shuffle on facts**.

---

## 📂 Repository Structure

```text
.
├── producer/
│   └── telecom_producer.py
├── spark_batch/
│   └── etl_dim_process.py
├── spark_streaming/
│   └── transform_cdr_data.py
├── snowflake/
│   ├── 01_warehouse_setup.sql
│   ├── 02_dim_tables.sql
│   ├── 03_fact_table.sql
│   ├── 04_dim_date_time_population.sql
│   ├── 05_bad_records.sql
│   ├── 06_audit_log.sql
│   └── 07_incremental_load_task.sql
├── power_bi/
│   └── telecom_dashboard.pbix
├── docs/
│   └── architecture.png
├── requirements.txt
├── .gitignore
└── README.md
```

---

## 🛠️ Technology Stack

<div align="center">

| Layer | Technologies |
|:-----:|:-------------|
| **Streaming Ingestion** | ![Kafka](https://img.shields.io/badge/Kafka-231F20?style=flat-square&logo=apachekafka&logoColor=white) ![Python](https://img.shields.io/badge/kafka--python-3776AB?style=flat-square&logo=python&logoColor=white) |
| **Batch Ingestion** | ![HDFS](https://img.shields.io/badge/HDFS-66CCFF?style=flat-square&logo=apachehadoop&logoColor=black) |
| **Processing** | ![Spark](https://img.shields.io/badge/PySpark-E25A1C?style=flat-square&logo=apachespark&logoColor=white) |
| **Data Warehouse** | ![Snowflake](https://img.shields.io/badge/Snowflake-29B5E8?style=flat-square&logo=snowflake&logoColor=white) |
| **BI / Analytics** | ![Power BI](https://img.shields.io/badge/Power_BI-F2C811?style=flat-square&logo=powerbi&logoColor=black) |
| **Security** | 🔐 RSA Key-Pair Authentication |

</div>

---

## 🚀 How to Run

<details>
<summary><b>📋 Prerequisites</b></summary>

- Ubuntu 22.04 (VirtualBox VM)
- Java 8 or 11
- Python 3.10 + `venv`
- Kafka 3.x on `localhost:9094`
- HDFS on `hdfs://localhost:9000`
- Snowflake account with RSA Key-Pair configured
- Snowflake objects: `CDR_WH`, `CDR_DB`, `STG` schema, `MY_STREAMING_STAGE`

</details>

<details>
<summary><b>⚙️ Step 1 — Install dependencies</b></summary>

```bash
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```

</details>

<details>
<summary><b>🟦 Step 2 — Run the Batch Dimension ETL (HDFS → DIM)</b></summary>

```bash
spark-submit spark_batch/etl_dim_process.py
```

Reads CSVs from HDFS → loads `STG_DIM_*` → applies Data Quality → `MERGE` into `DIM_*`.

</details>

<details>
<summary><b>📨 Step 3 — Start the Kafka Producer</b></summary>

```bash
python producer/telecom_producer.py
```

Simulates live CDR generation from telecom towers.

</details>

<details>
<summary><b>🟥 Step 4 — Run the Real-Time Streaming Pipeline</b></summary>

```bash
spark-submit spark_streaming/transform_cdr_data.py
```

Consumes CDRs → applies 12 quality rules → computes Date/Time keys → joins with Dimensions → writes to `STG_TABLE`.

</details>

<details>
<summary><b>❄️ Step 5 — Snowflake Incremental Load</b></summary>

Run the SQL scripts in `snowflake/` in order, then activate the Task:

```sql
ALTER TASK CDR_DB.STG.INCREMENTAL_LOAD_FACT_TASK RESUME;
```

</details>

<details>
<summary><b>📊 Step 6 — Open Power BI</b></summary>

Open `power_bi/telecom_dashboard.pbix` and refresh the model.

</details>

---

## 🧪 Data Quality — 6 Dimensions

All quality rules are applied **in Spark before Snowflake**, so dirty data never enters the warehouse.

<div align="center">

| Dimension | Rule | Example |
|:---------:|:-----|:--------|
| ✅ **Completeness** | No NULLs in critical fields | `call_id`, `customer_id`, `tower_id`, `region`, `call_type` |
| 🔑 **Uniqueness** | Prevent duplicates | `MERGE ... ON call_id` |
| 📋 **Validity** | Value must be in allowed set | `call_type IN ('Voice','SMS','Data','Roaming')` |
| 🔗 **Consistency** | Logical field relation | `end_time >= start_time` |
| ⏰ **Timeliness** | Event must not be in the future | `event_time <= current_timestamp()` |
| 🎯 **Accuracy** | Value within valid range | `duration >= 0`, `cost >= 0` |

</div>

### 🚨 Quarantine Strategy

Records that fail **any** rule are written to `BAD_RECORDS`:

```json
{
  "failure_reason": "NULL customer_id",
  "ingestion_time": "2026-12-28T14:30:00Z",
  "raw_record":     "{...}"
}
```

> ✅ No data is silently lost.  
> ✅ Root-cause analysis is always possible.

---

## 🧱 Star Schema Model

### Dimension Tables

| Table | Surrogate Key | Natural Key | Attributes |
|:-----:|:-------------:|:-----------:|:-----------|
| `DIM_CUSTOMER` | `customer_key` | `customer_id` | — |
| `DIM_TOWER` | `tower_key` | `tower_id` | `region` |
| `DIM_CALL_TYPE` | `call_type_key` | `call_type` | — |
| `DIM_DATE` | `date_key` (YYYYMMDD) | `full_date` | `year`, `month`, `day_name`, `quarter` |
| `DIM_TIME` | `time_key` (HHMM) | `hour`, `minute` | — |

### Fact Table

<div align="center">

**`FACT_TABLE_CDR`**

| Column | Type | Role |
|:------:|:----:|:-----|
| `call_id` | STRING | Degenerate Dimension |
| `customer_key` | NUMBER | FK → `DIM_CUSTOMER` |
| `tower_key` | NUMBER | FK → `DIM_TOWER` |
| `call_type_key` | NUMBER | FK → `DIM_CALL_TYPE` |
| `start_date_key` | NUMBER | FK → `DIM_DATE` |
| `end_date_key` | NUMBER | FK → `DIM_DATE` |
| `start_time_key` | NUMBER | FK → `DIM_TIME` |
| `end_time_key` | NUMBER | FK → `DIM_TIME` |
| `event_time` | TIMESTAMP_NTZ | Audit column |
| `duration` | DOUBLE | Measure |
| `cost` | DOUBLE | Measure |

</div>

### ⚙️ Design Decisions

> - 🚫 **No physical FOREIGN KEY constraints** — best practice for streaming warehouses (Snowflake performance).
> - ✅ **Referential integrity** enforced logically via `LEFT JOIN` in Spark.
> - 🎭 **`start_*` / `end_*` are Role-Playing Dimensions** — enables midnight-crossing call analysis.
> - ⚡ **`date_key` / `time_key` computed in Spark** — no `JOIN` with `DIM_DATE` / `DIM_TIME` needed.

---

## 🔁 Incremental Load (Idempotency)

Spark Streaming writes to `STG_TABLE` in `append` mode. A Snowflake **Task** merges into `FACT_TABLE_CDR` every minute.

```sql
MERGE INTO CDR_DB.STG.FACT_TABLE_CDR AS target
USING CDR_DB.STG.STG_TABLE AS source
ON target.call_id = source.call_id
WHEN NOT MATCHED THEN INSERT (...);
```

After merging, the Task:
1. Logs the run in `AUDIT_LOG`.
2. Truncates `STG_TABLE`.

> **🎯 Result:** Even if Spark restarts and re-sends messages from the last checkpoint, `FACT_TABLE_CDR` **never contains duplicates**.

---

## 🔐 Security

- 🔑 **Snowflake authentication:** RSA Key-Pair (no passwords)
- 🚫 **Private key is never committed** (`.gitignore` protected)
- 🌐 **Environment variables:**

```bash
SF_URL=https://<org>-<account>.snowflakecomputing.com
SF_USER=your_user
SF_DATABASE=CDR_DB
SF_SCHEMA=STG
SF_WAREHOUSE=CDR_WH
SF_ROLE=ACCOUNTADMIN
SF_STAGE=MY_STREAMING_STAGE
KAFKA_SERVERS=localhost:9094
KAFKA_TOPIC=cdr_topic
SNOWFLAKE_KEY_PATH=/home/eng-mohammed/rsa_key_pkcs8.der
```

> All loaded via `os.getenv()` — **no hardcoded secrets**.

---

## 🧠 Challenges & Solutions

<details>
<summary><b>🐛 <code>to_timestamp</code> silently produced NULLs</b></summary>

**Problem:** Spark parsed timestamps to NULL without errors, causing empty data in Snowflake.  
**Solution:** Kept timestamp as string until needed, validated with `printSchema()`, only cast when format matched.

</details>

<details>
<summary><b>🐛 <code>df_quality.tower_id</code> failed on Streaming DataFrame</b></summary>

**Problem:** Streaming DataFrames don't support attribute access (`df.col`).  
**Solution:** Switched to `col("tower_id")`.

</details>

<details>
<summary><b>🐛 <code>MERGE INTO TABLE ...</code> syntax error</b></summary>

**Problem:** Snowflake `MERGE` doesn't accept the `TABLE` keyword.  
**Solution:** Removed it → `MERGE INTO CDR_DB.STG.FACT_TABLE_CDR AS target`.

</details>

<details>
<summary><b>🐛 <code>CREATE TABLE</code> with FKs failed (type mismatch)</b></summary>

**Problem:** PK/FK type mismatch in Snowflake.  
**Solution:** Removed physical FKs — best practice for streaming. Enforced integrity via `LEFT JOIN` in Spark.

</details>

<details>
<summary><b>🐛 Kafka consumer <code>OffsetOutOfRange</code></b></summary>

**Problem:** Consumer failed after long downtime (messages expired).  
**Solution:** Tuned `startingOffsets` + checkpoint strategy; documented Kafka retention requirements.

</details>

<details>
<summary><b>🐛 Docker Hub geo-blocking</b></summary>

**Problem:** Region-blocked from Docker Hub.  
**Solution:** Used local Kafka installation + VPN for dependency downloads.

</details>

<details>
<summary><b>🐛 <code>UnknownHostException</code> on Snowflake host</b></summary>

**Problem:** Malformed `sfURL`.  
**Solution:** Fixed URL format and verified DNS resolution.

</details>

---

## 📊 Power BI — Analytics Layer

```mermaid
erDiagram
    FACT_TABLE_CDR }o--|| DIM_CUSTOMER : "customer_key"
    FACT_TABLE_CDR }o--|| DIM_TOWER : "tower_key"
    FACT_TABLE_CDR }o--|| DIM_CALL_TYPE : "call_type_key"
    FACT_TABLE_CDR }o--|| DIM_DATE : "start_date_key (Active)"
    FACT_TABLE_CDR }o--|| DIM_DATE : "end_date_key (Inactive)"
    FACT_TABLE_CDR }o--|| DIM_TIME : "start_time_key (Active)"
    FACT_TABLE_CDR }o--|| DIM_TIME : "end_time_key (Inactive)"
```

> 💡 `end_*` relationships are **inactive** — use `USERELATIONSHIP()` in DAX for midnight-crossing analysis.  
> 💡 A copy of `DIM_DATE` (`DIM_DATE_END`) can be added as a **Role-Playing Dimension** for easier reporting.

---

## 📈 Sample Business Questions Solved

| 🎯 Question | 📊 Dimension Used |
|:------------|:-----------------:|
| 🏆 Top 10 customers by revenue | `DIM_CUSTOMER` |
| 🌍 Revenue per city | `DIM_TOWER.region` |
| 📞 Average duration per call type | `DIM_CALL_TYPE` |
| ⏰ Peak hours analysis | `DIM_TIME.hour` |
| 📅 Weekend vs weekday call volume | `DIM_DATE.day_name` |
| 🌙 Midnight-crossing calls | `start_date_key <> end_date_key` |
| 📊 Monthly & quarterly revenue | `DIM_DATE.month`, `quarter` |

---

## 📝 License

This project is provided for **educational and portfolio purposes**.

---

## 👨‍💻 Author

<div align="center">

### **Eng. Ahmed Elrayah**
**Data Engineer**

[![GitHub](https://img.shields.io/badge/GitHub-181717?style=for-the-badge&logo=github&logoColor=white)](https://github.com/AhmedElrayah2)
[![LinkedIn](https://img.shields.io/badge/LinkedIn-0077B5?style=for-the-badge&logo=linkedin&logoColor=white)](https://www.linkedin.com/in/ahmed-elrayah/)
[![Email](https://img.shields.io/badge/Email-D14836?style=for-the-badge&logo=gmail&logoColor=white)](mailto:ahmedalriah85@gmail.com)

</div>

---

## 🙏 Acknowledgements

- 🟠 Apache Spark & Kafka communities
- ❄️ Snowflake documentation
- 📊 Power BI community

---

<div align="center">

**⭐ If you found this project useful, please consider giving it a star!**

</div>
