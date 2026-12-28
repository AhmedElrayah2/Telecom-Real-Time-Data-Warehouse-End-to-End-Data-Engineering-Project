from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, to_timestamp, window, count, to_date,col, when, concat, lit,coalesce,broadcast,lpad,hour,minute,date_format
from pyspark.sql.types import StructType, StringType, IntegerType,DoubleType,StructField
from pyspark.sql.functions import col, when, current_timestamp
import base64

def consume_kafka_flattened():
    spark = SparkSession.builder \
        .appName("KafkaToSnowflakeFlat") \
        .master("local[*]") \
        .config("spark.jars.packages", 
                "org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.1,"
                "org.apache.commons:commons-pool2:2.11.1,"
                "org.slf4j:slf4j-api:1.7.36,"
                "net.snowflake:snowflake-jdbc:3.13.17,"
                "net.snowflake:spark-snowflake_2.12:2.10.0") \
        .getOrCreate()
        # 2. الـ Schema (بناءً على كود الـ Producer)
    cdr_schema = StructType([
    StructField("call_id", StringType(), True),
    StructField("customer_id", StringType(), True),
    StructField("tower_id", StringType(), True),
    StructField("region", StringType(), True),
    StructField("call_type", StringType(), True),
    StructField("event_time", StringType(), True),
    StructField("start_time", StringType(), True),
    StructField("end_time", StringType(), True),
    StructField("duration", DoubleType(), True),
    StructField("cost", DoubleType(), True),
       ])


    # 3. القراءة من Kafka
    df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "localhost:9094") \
        .option("subscribe", "cdr_topic") \
        .option("startingOffsets", "earliest") \
        .option("maxOffsetsPerTrigger", 1000) \
        .load()
    
    # 4. المعالجة (Parsing + Time Conversion)
    json_df = df.selectExpr("CAST(value AS STRING) as json_str") \
        .select(from_json(col("json_str"), cdr_schema).alias("data")) \
        .select("data.*") \
        .withColumn("event_time", to_timestamp(col("event_time")))
    
    json_df.printSchema()

     # إعدادات Snowflake (مشتركة)
    with open('/home/eng-mohammed/rsa_key_pkcs8.der', "rb") as key_file:
        private_key_bytes = key_file.read()
        private_key_b64 = base64.b64encode(private_key_bytes).decode("utf-8")

    sfOptions = {
        "sfURL": "https://ZVVDFTT-XX10748.snowflakecomputing.com",
        "sfUser": "A7MEDALRIAH",
        "sfDatabase": "CDR_DB",
        "sfSchema": "STG",
        "sfWarehouse": "CDR_WH",
        "sfRole": "ACCOUNTADMIN",
        "pem_private_key": private_key_b64,
        "streaming_stage": "MY_STRIMING_STAGE" 
    }

    print("connrecting successful with snowfalake")





    #------DATA QUALITY---------



    print("🔍 Applying Data Quality Checks...")

        # =====================================================================
        # 1. فحص الاكتمال (NOT NULL) للأعمدة النصية
        # =====================================================================
        
    # 1. Data Quality (السطر 84-96)
    df_quality = json_df \
        .filter(col("call_id").isNotNull()) \
        .filter(col("customer_id").isNotNull()) \
        .filter(col("tower_id").isNotNull()) \
        .filter(col("region").isNotNull()) \
        .filter(col("call_type").isNotNull()) \
        .filter(col("call_type").isin("Voice", "SMS", "Data", "Roaming")) \
        .filter((col("duration") >= 0) & (col("cost") >= 0)) \
        .filter(col("start_time").isNotNull()) \
        .filter(col("end_time").isNotNull()) \
        .filter(col("end_time") >= col("start_time")) \
        .filter(col("event_time") <= current_timestamp())

    print("✅ Data Quality applied successfully!")

    # 2. البيانات السيئة (قبل إضافة المفاتيح)
    df_bad = json_df.exceptAll(df_quality)

    df_bad = df_bad.withColumn(
    "failure_reason",
    when(col("call_id").isNull(), "NULL call_id")
    .when(col("customer_id").isNull(), "NULL customer_id")
    .when(col("tower_id").isNull(), "NULL tower_id")
    .when(col("call_type").isNull() | ~col("call_type").isin("Voice", "SMS", "Data", "Roaming"), "Invalid call_type")
    .when(col("duration") < 0, "Negative duration")
    .when(col("cost") < 0, "Negative cost")
    .when(col("end_time") < col("start_time"), "end_time < start_time")
    .otherwise("Unknown reason")
    ).withColumn("ingestion_time", current_timestamp())
 

        # 8. الكتابة إلى BAD_RECORDS
    def write_bad_records(batch_df, batch_id):
        if batch_df.count() > 0:
            batch_df.write.format("net.snowflake.spark.snowflake") \
                .options(**sfOptions) \
                .option("dbtable", "BAD_RECORDS") \
                .mode("append") \
                .save()
            print(f"✅ Batch {batch_id}: {batch_df.count()} bad records written.")

        query_bad = df_bad.writeStream \
        .foreachBatch(write_bad_records) \
        .option("checkpointLocation", "/tmp/sf_checkpoint_bad") \
        .trigger(processingTime="15 seconds") \
        .start()

    # 3. حساب date_key و time_key (بعد Data Quality، قبل Joins)
    df_quality = df_quality \
        .withColumn("start_date_key", date_format(col("start_time"), "yyyyMMdd").cast("int")) \
        .withColumn("end_date_key", date_format(col("end_time"), "yyyyMMdd").cast("int")) \
        .withColumn("start_time_key",
            concat(
                lpad(hour(col("start_time")).cast("string"), 2, "0"),
                lpad(minute(col("start_time")).cast("string"), 2, "0")
            ).cast("int")
        ) \
        .withColumn("end_time_key",
            concat(
                lpad(hour(col("end_time")).cast("string"), 2, "0"),
                lpad(minute(col("end_time")).cast("string"), 2, "0")
            ).cast("int")
        )
    print("Success Genaration time and date key")
    #-----read collmns from dim tables

    dim_tower_df = spark.read.format("net.snowflake.spark.snowflake") \
        .options(**sfOptions) \
        .option("query", "SELECT tower_key, tower_id,region FROM STG.DIM_TOWER") \
        .load()

        # 2.2 جدول العملاء
    dim_customer_df = spark.read.format("net.snowflake.spark.snowflake") \
            .options(**sfOptions) \
            .option("query", "SELECT customer_key, customer_id FROM STG.DIM_CUSTOMER") \
            .load()

        # 2.3 جدول أنواع المكالمات
    dim_call_type_df = spark.read.format("net.snowflake.spark.snowflake") \
            .options(**sfOptions) \
            .option("query", "SELECT call_type_key, call_type FROM STG.DIM_CALL_TYPE") \
            .load()
        

            

    print("🔗 Joining with Dimensions...")


    print("df_quality columns:",df_quality.columns)

    final_fact_df = df_quality \
            .join(broadcast(dim_tower_df), "tower_id", "left") \
            .join(broadcast(dim_customer_df), "customer_id", "left") \
            .join(broadcast(dim_call_type_df), "call_type", "left")\
            .select(
            col("call_id").alias("call_id"),
            col("customer_key").alias("customer_key"),
            col("tower_key").alias("tower_key"),
            col("call_type_key").alias("call_type_key"),
            col("start_date_key").alias("start_date_key"),
            col("end_date_key").alias("end_date_key"),
            col("start_time_key").alias("start_time_key"),
            col("end_time_key").alias("end_time_key"),
            col("event_time").alias("event_time"),
            col("duration").alias("duration"),
            col("cost").alias("cost")
        )
        
    print("🔗 Success joining with Dimensions...")

     # كتابة البيانات الخام إلى raw_users
    query_raw = final_fact_df.writeStream \
        .format("net.snowflake.spark.snowflake") \
        .options(**sfOptions) \
        .option("dbtable","STAG_TABLE")\
        .option("checkpointLocation", "/tmp/check_cdr_data") \
        .trigger(processingTime="30 seconds") \
        .outputMode("append") \
        .start()


    # إبقاء السكربت يعمل
    query_raw.awaitTermination()


if __name__ == "__main__":
    consume_kafka_flattened()
