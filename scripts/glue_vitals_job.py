from pyspark.sql.functions import col, to_timestamp, to_date

vitals = glueContext.create_dynamic_frame.from_catalog(
    database="healthcare_db",
    table_name="vitals_raw"
)

df = vitals.toDF()

# Convert timestamp
df = df.withColumn("event_time", to_timestamp("timestamp"))
df = df.withColumn("event_date", to_date("event_time"))

# Remove invalid vitals
df = df.filter(col("heart_rate").between(30,200))
df = df.filter(col("oxygen_level") > 70)

# Deduplicate
df = df.dropDuplicates(["device_id","event_time"])

# Write bad records
bad_df = df.filter(col("patient_id").isNull())

bad_df.write.mode("append").parquet(
 "s3://Healthcaredb-etl-pipeline
/bad_records/"
)

# Write processed data
df.write \
 .mode("append") \
 .partitionBy("event_date") \
 .parquet("s3://Healthcaredb-etl-pipeline
/processed/vitals/")