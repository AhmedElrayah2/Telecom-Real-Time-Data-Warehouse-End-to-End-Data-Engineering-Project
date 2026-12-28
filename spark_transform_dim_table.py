import os
import base64
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, trim, upper, lit, current_date, current_timestamp, to_json, struct,to_date

# ==========================================
# HELPER: LOGGING FUNCTION
# ==========================================
report_logs = []

def log_step(step_name, status=True, message=""):
    state = "SUCCESS" if status else "FAILED"
    line = f"[{state}] {step_name}" + (f" | {message}" if message else "")
    print(line)
    report_logs.append(line)

def write_report(report_path="/home/eng-mohammed/big_data_project/etl_report.txt"):
    with open(report_path, "w", encoding="utf-8") as f:
        f.write("\n".join(report_logs))

try:
    # ==========================================
    # STEP 1: CREATE SPARK SESSION
    # ==========================================
    spark = (
        SparkSession.builder
        .appName("Telecom_CDR_EDW_ETL")
        .master("local[*]")
        .config(
            "spark.jars.packages",
            "net.snowflake:snowflake-jdbc:3.13.37,"
            "net.snowflake:spark-snowflake_2.12:2.12.0"
        )
        .getOrCreate()
    )
    log_step("SparkSession created")

    # ==========================================
    # STEP 2: LOAD PRIVATE KEY (SECURE AUTH)
    # ==========================================
    key_path = "/home/eng-mohammed/rsa_key_pkcs8.der"

    if not os.path.exists(key_path):
        log_step("Private key check", False, "Missing key")
        

    with open(key_path, "rb") as kf:
        private_key_b64 = base64.b64encode(kf.read()).decode("utf-8")

    log_step("Private key loaded")

    # ==========================================
    # STEP 3: SNOWFLAKE CONNECTION CONFIG
    # ==========================================
    sfOptions = {
        "sfURL": "ZVVDFTT-XX10748.snowflakecomputing.com",
        "sfUser": "A7MEDALRIAH",
        "sfDatabase": "CDR_DB",
        "sfSchema": "STG",
        "sfWarehouse": "CDR_WH",
        "sfRole": "ACCOUNTADMIN",
        "pem_private_key": private_key_b64,
    }
    log_step("Snowflake config ready")

    # ==========================================
    # STEP 4: FILE MAPPING (SOURCE -> STAGING)
    # ==========================================
    csv_dir = "hdfs://localhost:9000/stage_dim"

    file_table_map = {
        "dim_customer.csv": "STG_DIM_CUSTOMER",
        "dim_tower.csv": "STG_DIM_TOWER",
        "dim_call_type.csv": "STG_DIM_CALL_TYPE",
    }
    log_step("File mapping loaded")

    # ==========================================
    # STEP 5: LOAD CSV FILES INTO STAGING
    # ==========================================
    for file, table in file_table_map.items():
        df = (
            spark.read.option("header", True)\
            .option("inferSchema", True)\
            .csv(os.path.join(csv_dir, file))
        )

        if df.count() == 0:
            log_step(f"{file}", False, "Empty file")
            continue

        df = df.dropDuplicates()

        (
            df.write.format("snowflake")\
            .options(**sfOptions)\
            .option("dbtable", table)\
            .mode("overwrite")\
            .save()
        )
        log_step(f"{file} loaded ")

    # ==========================================
    # STEP 6: READ FROM STAGING TABLES
    # ==========================================
    staging_dfs = {
        t: (
            spark.read.format("snowflake")\
            .options(**sfOptions)\
            .option("dbtable", t)\
            .load()
        )
        for t in file_table_map.values()
    }

    stg_customer = staging_dfs["STG_DIM_CUSTOMER"]
    stg_tower = staging_dfs["STG_DIM_TOWER"]
    stg_call_type = staging_dfs["STG_DIM_CALL_TYPE"]

    log_step("Staging loaded")

    # ==========================================
    # STEP 7: DATA QUALITY CHECK (BAD RECORDS)
    # ==========================================
    def check_bad_records(df, bad_condition, table_name, error_reason):
        bad_df = df.filter(bad_condition)
        good_df = df.filter(~bad_condition)
        count_bad = bad_df.count()

        if count_bad > 0:
            bad_to_save = bad_df.select(
                lit(table_name).alias("source_table"),
                lit(error_reason).alias("error_reason"),
                to_json(struct(*bad_df.columns)).alias("raw_record"),
                current_timestamp().alias("error_timestamp")
            )
            (
                bad_to_save.write
                .format("snowflake")
                .options(**sfOptions)
                .option("dbtable", "BAD_RECORDS")
                .option("column_mapping", "name")
                .mode("append")
                .save()
            )

        log_step(f"Data quality check ({table_name})", True, f"bad_count={count_bad}")
        return good_df, count_bad

    good_customer, bad_cust_cnt = check_bad_records(
        stg_customer,
        col("customer_id").isNull() | (trim(col("customer_id")) == ""),
        "STG_DIM_CUSTOMER",
        "Missing or empty customer_id"
    )
    good_customer = good_customer.withColumn("customer_id", trim(upper(col("customer_id"))))

    good_tower, bad_tower_cnt = check_bad_records(
        stg_tower,
        col("tower_id").isNull() | (trim(col("tower_id")) == "") |
        col("region").isNull() | (trim(col("region")) == ""),
        "STG_DIM_TOWER",
        "Missing or empty tower_id or region"
    )
    good_tower = good_tower.withColumn("tower_id", trim(upper(col("tower_id")))) \
                           .withColumn("region", trim(col("region")))

    good_call_type, bad_type_cnt = check_bad_records(
        stg_call_type,
        col("call_type").isNull() | (trim(col("call_type")) == ""),
        "STG_DIM_CALL_TYPE",
        "Missing or empty call_type"
    )
    good_call_type = good_call_type.withColumn("call_type", trim(col("call_type")))

    total_bad = bad_cust_cnt + bad_tower_cnt + bad_type_cnt

    # ==========================================
       # ==========================================
    # STEP 8: DIM_CUSTOMER BUILD 
   # ==========================================
    # HELPERS (put these once, before STEP 8)
    # ==========================================
    def run_sql(sql):
        spark._jvm.net.snowflake.spark.snowflake.Utils.runQuery(sfOptions, sql)

    def write_tmp(df, tmp_table):
        # the connector creates the temp table with the DataFrame's own columns
        (
            df.write
            .format("snowflake")
            .options(**sfOptions)
            .option("dbtable", tmp_table)
            .mode("overwrite")
            .save()
        )

    # ==========================================
    # STEP 8: DIM_CUSTOMER
    # ==========================================
    dim_customer_df = (
        good_customer
        .dropDuplicates(["customer_id"])
        .select(col("customer_id").alias("CUSTOMER_ID"))
    )
    dim_customer_df.printSchema()
    dim_customer_df.show(5, truncate=False)

    write_tmp(dim_customer_df, "TMP_DIM_CUSTOMER")
    run_sql("""
        MERGE INTO CDR_DB.STG.DIM_CUSTOMER t
        USING CDR_DB.STG.TMP_DIM_CUSTOMER s
          ON t.customer_id = s.CUSTOMER_ID
        WHEN NOT MATCHED THEN
          INSERT (customer_id) VALUES (s.CUSTOMER_ID)
    """)
    log_step("DIM_CUSTOMER loaded")

    # ==========================================
    # STEP 9: OTHER DIMENSIONS
    # ==========================================
    # DIM_TOWER (Type 1: insert new, update region if it changed)
    dim_tower_df = (
        good_tower
        .dropDuplicates(["tower_id"])
        .select(
            col("tower_id").alias("TOWER_ID"),
            col("region").alias("REGION"),
        )
    )
    dim_tower_df.printSchema()
    dim_tower_df.show(5, truncate=False)

    write_tmp(dim_tower_df, "TMP_DIM_TOWER")
    run_sql("""
        MERGE INTO CDR_DB.STG.DIM_TOWER t
        USING CDR_DB.STG.TMP_DIM_TOWER s
          ON t.tower_id = s.TOWER_ID
        WHEN MATCHED AND t.region <> s.REGION THEN
          UPDATE SET t.region = s.REGION
        WHEN NOT MATCHED THEN
          INSERT (tower_id, region) VALUES (s.TOWER_ID, s.REGION)
    """)
    log_step("DIM_TOWER loaded")

    # DIM_CALL_TYPE (Type 1)
    dim_call_type_df = (
        good_call_type
        .dropDuplicates(["call_type"])
        .select(col("call_type").alias("CALL_TYPE"))
    )
    dim_call_type_df.printSchema()
    dim_call_type_df.show(5, truncate=False)

    write_tmp(dim_call_type_df, "TMP_DIM_CALL_TYPE")
    run_sql("""
        MERGE INTO CDR_DB.STG.DIM_CALL_TYPE t
        USING CDR_DB.STG.TMP_DIM_CALL_TYPE s
          ON t.call_type = s.CALL_TYPE
        WHEN NOT MATCHED THEN
          INSERT (call_type) VALUES (s.CALL_TYPE)
    """)
    log_step("DIM_CALL_TYPE loaded")

    # ==========================================
    # STEP 10: AUDIT LOG
    # ==========================================
    total_records = dim_customer_df.count() + dim_tower_df.count() + dim_call_type_df.count()

    audit_df = spark.createDataFrame(
        [("CDR_WH", "SUCCESS", total_records, f"bad_records={total_bad}")],
        ["ETL_JOB_NAME", "STATUS", "RECORDS_PROCESSED", "MESSAGE"],)\
        .withColumn("RUN_TIMESTAMP",current_timestamp())
    
    audit_df.printSchema()
    audit_df.show(5, truncate=False)
    

    
    (
        audit_df.write
        .format("snowflake")
        .options(**sfOptions)
        .option("dbtable", "ETL_AUDIT_LOG_STG")
        .option("column_mapping", "name")
        .mode("append")
        .save()
    )
    log_step("Audit saved")

except Exception as e:
    log_step("ETL FAILED", False, str(e))

finally:
    write_report()
    if "spark" in locals():
        spark.stop()
