markdown

# 📡 Telecom Real-Time Data Warehouse — End-to-End Data Engineering Project ( Hadoop • Kafka • Spark • Snowflake • Power BI)

<p align="center">
  <img src="docs/architecture.png" alt="Architecture" width="100%"/>
</p>

---

## 🎯 Project Overview

This project is a **complete End-to-End Data Engineering pipeline** simulating a real-world **Telecom company** that generates Call Detail Records (CDRs) continuously from network towers.

It follows the **Lambda Architecture** (Batch + Streaming) — the industry-standard pattern for combining historical accuracy with real-time insight:

- **Batch pipeline (Dimensions)** → builds and maintains slowly-changing reference data (`DIM_CUSTOMER`, `DIM_TOWER`, `DIM_CALL_TYPE`, `DIM_DATE`, `DIM_TIME`).
- **Real-Time Streaming pipeline (Facts)** → ingests live CDRs from Kafka, applies Data Quality, enriches with dimensions, and loads into `FACT_TABLE_CDR`.

The final layer is a **Star Schema in Snowflake**, consumed by **Power BI** for analytics.

---

## 🏗️ Architecture

### High-Level Data Flow

```text
┌────────────────────────────┐        ┌────────────────────────────┐
│  HDFS / CRM Export (Batch) │        │  Kafka (Real-Time Stream)  │
│   dim_customer.csv         │        │   topic: cdr_topic         │
│   dim_tower.csv            │        └───────────┬────────────────┘
│   dim_call_type.csv        │                    │
└───────────┬────────────────┘                    ▼
            │                         ┌────────────────────────────┐
            ▼                         │ Spark Structured Streaming │
┌────────────────────────────┐        │  • Schema enforcement      │
│ Spark Batch (Dim ETL)      │        │  • Data Quality (12 rules) │
│  • Read CSV from HDFS      │        │  • Date/Time Keys          │
│  • Load → STG_DIM_*        │        │  • Broadcast Joins w/ DIM  │
│  • Data Quality + BAD_REC  │        └───────────┬────────────────┘
│  • MERGE → DIM_*           │                    │
└───────────┬────────────────┘                    ▼
            │                         ┌────────────────────────────┐
            ▼                         │  STG_TABLE (Snowflake)     │
┌────────────────────────────┐        └───────────┬────────────────┘
│ DIM_CUSTOMER               │                    │
│ DIM_TOWER                  │                    ▼
│ DIM_CALL_TYPE              │        ┌────────────────────────────┐
│ DIM_DATE                   │◄───────│ Snowflake Task (MERGE)     │
│ DIM_TIME                   │        │ STG_TABLE → FACT_TABLE_CDR │
└────────────────────────────┘        └───────────┬────────────────┘
                                                  │
                                                  ▼
                                      ┌────────────────────────────┐
                                      │ FACT_TABLE_CDR (Snowflake) │
                                      └───────────┬────────────────┘
                                                  │
                                                  ▼
                                      ┌────────────────────────────┐
                                      │  Power BI (Star Schema)    │
                                      └────────────────────────────┘

🔀 Batch vs Real-Time (الأهم في التصميم)

The pipeline is intentionally split into two separate flows, because Dimensions and Facts have fundamentally different characteristics:
Aspect	🟦 Dimensions → Batch	🟥 Facts → Real-Time Streaming
Source	HDFS (CSV exports from CRM / Network teams)	Kafka (cdr_topic) — live events
Nature	Slowly changing reference data	High-volume, continuous, event-based
Processing	Spark Batch (etl_dim_process.py)	Spark Structured Streaming (transform_cdr_data.py)
Triggers	Scheduled (nightly / hourly)	Continuous (Micro-batches every 30s)
Write Pattern	overwrite → STG → MERGE → DIM	append → STG_TABLE → MERGE → FACT
Keys	Surrogate Keys (*_key), AUTOINCREMENT	Uses Surrogate Keys via Broadcast Join
Data Quality	NULL/empty checks + trimming (in Batch)	12-rule Quality Gate (in Streaming)
Quarantine	Invalid rows → BAD_RECORDS	Invalid rows → BAD_RECORDS
Latency Target	Minutes-to-hours	Seconds

    🎯 Why this separation?

        Dimensions change rarely (new customer, new tower) → Batch is cheaper & simpler.

        Facts arrive continuously (millions of CDRs) → Streaming is mandatory.

        Joining Facts with Dimensions happens in Streaming using broadcast() because Dimensions are small and cached in memory — this avoids shuffling Facts.

📂 Repository Structure
text

.
├── producer/
│   └── telecom_producer.py             # Simulates telecom towers → Kafka
│
├── spark_batch/
│   └── etl_dim_process.py              # Batch: HDFS → STG_DIM → DIM
│
├── spark_streaming/
│   └── transform_cdr_data.py           # Streaming: Kafka → Quality → STG_TABLE
│
├── snowflake/
│   ├── 01_warehouse_setup.sql          # Warehouse, DB, Schema, Stage
│   ├── 02_dim_tables.sql               # DIM_* DDL
│   ├── 03_fact_table.sql               # FACT_TABLE_CDR DDL
│   ├── 04_dim_date_time_population.sql # DIM_DATE & DIM_TIME generation
│   ├── 05_bad_records.sql              # BAD_RECORDS DDL
│   ├── 06_audit_log.sql                # ETL_AUDIT_LOG_STG DDL
│   └── 07_incremental_load_task.sql    # MERGE Task: STG_TABLE → FACT
│
├── power_bi/
│   └── telecom_dashboard.pbix
│
├── docs/
│   └── architecture.png
│
├── requirements.txt
├── .gitignore
└── README.md

🛠️ Technology Stack
Layer	Tools
Streaming Ingestion	Apache Kafka, kafka-python
Batch Ingestion	HDFS (CSV from CRM export)
Processing	Apache Spark (PySpark) — Batch & Structured Streaming
Data Warehouse	Snowflake (MERGE, Tasks, Stages, RSA Auth)
BI / Analytics	Power BI (Star Schema, Active/Inactive Relationships)
Security	RSA Key-Pair authentication (no passwords)
SQL	DDL, MERGE, Window Functions, Joins, Aggregations
🚀 How to Run (Step by Step)
1. Prerequisites

    Ubuntu 22.04 (VirtualBox VM)

    Java 8 or 11

    Python 3.10 + venv

    Kafka 3.x running on localhost:9094

    HDFS running on hdfs://localhost:9000

    Snowflake account + RSA Key-Pair configured

    Snowflake objects: Warehouse CDR_WH, Database CDR_DB, Schema STG, Stage MY_STREAMING_STAGE

2. Install Python dependencies
bash

python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt

3. Batch Pipeline — Dimension ETL (HDFS → DIM)
bash

spark-submit spark_batch/etl_dim_process.py

This reads CSV files from HDFS, loads into STG_DIM_*, applies Data Quality, and merges into DIM_*.
4. Start the Kafka Producer (Simulating Telecom Towers)
bash

python producer/telecom_producer.py

5. Real-Time Pipeline — Fact Streaming (Kafka → STG_TABLE)
bash

spark-submit spark_streaming/transform_cdr_data.py

This consumes live CDRs, applies Data Quality, computes Date/Time keys, joins with Dimensions, and writes to STG_TABLE.
6. Snowflake Incremental Load

Run the SQL scripts in snowflake/ in order, then activate the Task:
sql

ALTER TASK CDR_DB.STG.INCREMENTAL_LOAD_FACT_TASK RESUME;

7. Power BI

Open power_bi/telecom_dashboard.pbix and refresh the model.
🧪 Data Quality — 6 Dimensions

All quality rules are applied in Spark before writing to Snowflake, ensuring that dirty data never enters the warehouse.
Dimension	Rule	Example (from code)
Completeness	No NULLs in critical fields	call_id, customer_id, tower_id, region, call_type
Uniqueness	Prevent duplicates	MERGE ... ON call_id in Snowflake
Validity	Value must be in allowed set	call_type IN ('Voice','SMS','Data','Roaming')
Consistency	Logical relation between fields	end_time >= start_time
Timeliness	Event must not be in the future	event_time <= current_timestamp()
Accuracy	Value within valid range	duration >= 0, cost >= 0

Quarantine:

Records failing any rule are written to BAD_RECORDS with:

    failure_reason — which rule failed

    ingestion_time — when it was rejected

    This guarantees no data is silently lost, and root-cause analysis (e.g. malformed producer) is possible.

🧱 Star Schema Model
Dimension Tables
Table	Surrogate Key	Natural Key	Attributes
DIM_CUSTOMER	customer_key	customer_id	—
DIM_TOWER	tower_key	tower_id	region
DIM_CALL_TYPE	call_type_key	call_type	—
DIM_DATE	date_key (YYYYMMDD)	full_date	year, month, day_name, quarter
DIM_TIME	time_key (HHMM)	hour, minute	—
Fact Table

FACT_TABLE_CDR:
Column	Type	Role
call_id	STRING	Degenerate Dimension
customer_key	NUMBER	FK → DIM_CUSTOMER
tower_key	NUMBER	FK → DIM_TOWER
call_type_key	NUMBER	FK → DIM_CALL_TYPE
start_date_key	NUMBER	FK → DIM_DATE
end_date_key	NUMBER	FK → DIM_DATE
start_time_key	NUMBER	FK → DIM_TIME
end_time_key	NUMBER	FK → DIM_TIME
event_time	TIMESTAMP_NTZ	Audit column
duration	DOUBLE	Measure
cost	DOUBLE	Measure

Notes:

    No physical FOREIGN KEY constraints in Snowflake (best practice for streaming performance).

    Referential integrity is enforced logically via LEFT JOIN in Spark.

    start_* / end_* are Role-Playing Dimensions — support midnight-crossing calls analysis.

    date_key and time_key are computed directly in Spark (no JOIN with DIM_DATE/DIM_TIME needed for lookup).

🔁 Incremental Load (Idempotency)

Spark Streaming writes to STG_TABLE in append mode. A Snowflake Task runs every minute:
sql

MERGE INTO CDR_DB.STG.FACT_TABLE_CDR AS target
USING CDR_DB.STG.STG_TABLE AS source
ON target.call_id = source.call_id
WHEN NOT MATCHED THEN INSERT (...);

After merging, the Task:

    Logs the run in AUDIT_LOG.

    Truncates STG_TABLE.

Result: Even if Spark restarts and re-sends messages from the last checkpoint, FACT_TABLE_CDR never contains duplicates.
🔐 Security

    Snowflake authentication uses RSA Key-Pair (no password).

    The private key is never committed (excluded via .gitignore).

    Required environment variables:

text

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

    These are read via os.getenv() in the code — no hardcoded secrets.

🧠 Challenges & Solutions (Lessons Learned)
Challenge	Solution
to_timestamp silently produced NULLs	Kept timestamp as string until needed, validated with printSchema(), and only cast when format matched.
df_quality.tower_id failed on Streaming DataFrame	Streaming DataFrames don't support attribute access → switched to col("tower_id").
MERGE INTO TABLE ... syntax error	Snowflake MERGE does not accept the TABLE keyword. Removed it.
CREATE TABLE with FKs failed (type mismatch)	Removed physical foreign keys — best practice for streaming warehouses. Enforced integrity via joins in Spark.
Kafka consumer failed after long downtime (OffsetOutOfRange)	Tuned startingOffsets + checkpoint strategy; documented retention requirements.
Docker Hub geo-blocking	Used local Kafka installation + VPN for dependency downloads.
UnknownHostException on Snowflake host	Fixed malformed sfURL and verified DNS resolution.
📊 Power BI — Analytics Layer

The .pbix file contains a Star Schema model:
text

FACT_TABLE_CDR
 ├── customer_key ──────► DIM_CUSTOMER (1:*, Active)
 ├── tower_key ─────────► DIM_TOWER    (1:*, Active)
 ├── call_type_key ─────► DIM_CALL_TYPE (1:*, Active)
 ├── start_date_key ────► DIM_DATE     (1:*, Active)
 ├── end_date_key ──────► DIM_DATE     (1:*, Inactive)
 ├── start_time_key ────► DIM_TIME     (1:*, Active)
 └── end_time_key ──────► DIM_TIME     (1:*, Inactive)

Notes:

    end_* relationships are inactive; use USERELATIONSHIP() in DAX for midnight-crossing analysis.

    A copy of DIM_DATE (e.g. DIM_DATE_END) can be added as a Role-Playing Dimension for easier reporting.

📈 Sample Business Questions Solved

    🏆 Top 10 customers by total revenue

    🌍 Revenue per city (via DIM_TOWER.region)

    📞 Average duration per call type

    ⏰ Peak hours analysis (via DIM_TIME.hour)

    📅 Weekend vs weekday call volume (via DIM_DATE.day_name)

    🌙 Midnight-crossing calls (start_date_key <> end_date_key)

    📊 Monthly & quarterly revenue (via DIM_DATE.month, quarter)

📝 License

This project is provided for educational and portfolio purposes.
👨‍💻 Author

Eng. Ahmed Elrayah — Data Engineer
🔗 GitHub
📧 your.email@example.com
🙏 Acknowledgements

    Apache Spark & Kafka communities

    Snowflake documentation

    Power BI community

⭐ If you found this project useful, please consider giving it a star!
