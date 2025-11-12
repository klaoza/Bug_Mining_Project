from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, expr
from pyspark.sql.types import StructType, StringType, TimestampType


# ==============================
# SPARK SESSION CONFIGURATION
# ==============================
spark = (
    SparkSession.builder
        .appName("BugVulnUnifiedStream")
        # Cassandra
        .config("spark.cassandra.connection.host", "cassandra")
        .config("spark.cassandra.connection.port", "9042")
        # ✅ HDFS (correct port)
        .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:8020")
        # Optimization
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

print("✅ SparkSession initialized successfully")
print("✅ Connected to Cassandra (cassandra:9042) and HDFS (namenode:8020)")

# ==============================
# DEFINE SCHEMA
# ==============================
schema = (
    StructType()
        .add("id", StringType())
        .add("repository", StringType())
        .add("title", StringType())
        .add("body", StringType())
        .add("label", StringType())
        .add("severity", StringType())
        .add("technology", StringType())
        .add("created_at", TimestampType())
)

# ==============================
# KAFKA SOURCE
# ==============================
print("🚀 Starting Kafka stream from topic 'bug-vuln-issues'")

df_raw = (
    spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", "kafka:9092")
        .option("subscribe", "bug-vuln-issues")
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
)

# Convert Kafka binary -> JSON string
json_df = df_raw.selectExpr("CAST(value AS STRING) as json_str")

# Parse JSON payload
parsed_df = (
    json_df
        .select(from_json(col("json_str"), schema).alias("data"))
        .select("data.*")
)

# Generate new UUID for every record (avoid duplicates)
parsed_df = parsed_df.withColumn("id", expr("uuid()"))

# Align with Cassandra schema
expected_columns = [
    "id", "repository", "title", "body",
    "label", "severity", "technology", "created_at"
]
parsed_df = parsed_df.select(*expected_columns)

print("✅ Schema aligned with Cassandra:")
parsed_df.printSchema()

# ==============================
# DEBUG OUTPUT (optional console)
# ==============================
debug_query = (
    parsed_df.writeStream
        .format("console")
        .option("truncate", "true")
        .outputMode("append")
        .option("numRows", 5)
        .trigger(processingTime="30 seconds")
        .start()
)

# ==============================
# WRITE TO CASSANDRA
# ==============================
print("📝 Writing to Cassandra: devops.bug_vuln_issues")

cassandra_query = (
    parsed_df.writeStream
        .format("org.apache.spark.sql.cassandra")
        .option("keyspace", "devops")
        .option("table", "bug_vuln_issues")
        .option("checkpointLocation", "hdfs://namenode:8020/tmp/checkpoints/cassandra")
        .outputMode("append")
        .trigger(processingTime="30 seconds")
        .start()
)

# ==============================
# WRITE TO HDFS (Parquet)
# ==============================
print("📦 Archiving stream data to HDFS (/data/bug_vuln_issues)")

hdfs_query = (
    parsed_df.writeStream
        .format("parquet")
        .option("path", "hdfs://namenode:8020/data/bug_vuln_issues")
        .option("checkpointLocation", "hdfs://namenode:8020/tmp/checkpoints/hdfs")
        .outputMode("append")
        .trigger(processingTime="30 seconds")
        .start()
)

# ==============================
# AWAIT TERMINATION
# ==============================
print("⏳ Streaming to Cassandra and HDFS ...")
spark.streams.awaitAnyTermination()
print("✅ Streaming job terminated")