from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, expr, concat_ws, udf
from pyspark.sql.types import StructType, StringType, TimestampType, IntegerType, DoubleType
from pyspark.ml import PipelineModel
from pyspark.ml.clustering import KMeansModel
import re

# ==============================
# TEXT CLEANING UDF
# ==============================
def clean_text(text):
    """Clean text similar to training preprocessing"""
    if text is None:
        return ""
    text = text.lower()
    text = re.sub(r'http\S+|www\.\S+', '', text)  # Remove URLs
    text = re.sub(r'[^a-z0-9\s]', ' ', text)  # Remove special chars
    text = re.sub(r'\s+', ' ', text).strip()  # Remove extra spaces
    return text

clean_text_udf = udf(clean_text, StringType())
from pyspark.sql.functions import udf
from pyspark.sql.types import ArrayType, DoubleType

def vector_to_array_safe(v):
    """Convert Spark DenseVector/SparseVector → Python list of floats"""
    if v is None:
        return []
    try:
        return v.toArray().tolist()  # DenseVector
    except Exception:
        # SparseVector
        return [float(x) for x in v.values]

vector_to_array_udf = udf(vector_to_array_safe, ArrayType(DoubleType()))


# ==============================
# SPARK SESSION CONFIGURATION
# ==============================
spark = (
    SparkSession.builder
        .appName("BugVulnUnifiedStream_WithML")
        # Cassandra
        .config("spark.cassandra.connection.host", "cassandra")
        .config("spark.cassandra.connection.port", "9042")
        # HDFS
        .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:8020")
        # Optimization
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

print("✅ SparkSession initialized successfully")
print("✅ Connected to Cassandra (cassandra:9042) and HDFS (namenode:8020)")

# ==============================
# LOAD TRAINED MODELS
# ==============================
print("🔄 Loading trained ML models from HDFS...")

try:
    tfidf_model = PipelineModel.load("hdfs://namenode:8020/models/so_tfidf_pipeline")
    cluster_model = KMeansModel.load("hdfs://namenode:8020/models/so_kmeans_clusters")
    classifier_model = PipelineModel.load("hdfs://namenode:8020/models/so_lr_classifier")
    print("✅ All models loaded successfully!")
except Exception as e:
    print(f"❌ Error loading models: {e}")
    print("⚠️  Make sure you've run train_so_model.py first to train and save the models")
    spark.stop()
    exit(1)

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

# ==============================
# APPLY ML PIPELINE
# ==============================
print("🤖 Applying ML models to streaming data...")

# 1️⃣ Prepare text for ML (clean and combine title + body)
ml_df = parsed_df.withColumn(
    "clean_title", 
    clean_text_udf(col("title"))
).withColumn(
    "clean_body", 
    clean_text_udf(col("body"))
).withColumn(
    "text", 
    concat_ws(" ", col("clean_title"), col("clean_body"))
)

# 2️⃣ Apply TF-IDF transformation
ml_df = tfidf_model.transform(ml_df)

# 3️⃣ Apply clustering
ml_df = cluster_model.transform(ml_df)

# 4️⃣ Apply classification (bug vs vulnerability)
ml_df = classifier_model.transform(ml_df)

# 5️⃣ Select final columns for output
# 5️⃣ Select final columns for output
output_df = ml_df.withColumn("prob_array", vector_to_array_udf(col("probability"))) \
    .select(
        "id",
        "repository",
        "title",
        "body",
        "label",
        col("prediction").alias("ml_predicted_label"),
        col("cluster").alias("ml_cluster"),
        col("prob_array")[1].alias("ml_confidence"),  # ✅ works without vector_to_array()
        "severity",
        "technology",
        "created_at"
    )

print("✅ ML pipeline applied successfully")
output_df.printSchema()

# ==============================
# DEBUG OUTPUT (console with predictions)
# ==============================
debug_query = (
    output_df.select(
        "repository", 
        "label", 
        "ml_predicted_label", 
        "ml_cluster",
        "ml_confidence"
    ).writeStream
        .format("console")
        .option("truncate", "false")
        .outputMode("append")
        .option("numRows", 5)
        .trigger(processingTime="30 seconds")
        .start()
)

# ==============================
# WRITE TO CASSANDRA (with predictions)
# ==============================
print("📝 Writing to Cassandra with ML predictions: devops.bug_vuln_issues_ml")

# Note: You'll need to create a new table with additional ML columns
# CREATE TABLE IF NOT EXISTS devops.bug_vuln_issues_ml (
#     id UUID PRIMARY KEY,
#     repository TEXT,
#     title TEXT,
#     body TEXT,
#     label TEXT,
#     ml_predicted_label TEXT,
#     ml_cluster INT,
#     ml_confidence DOUBLE,
#     severity TEXT,
#     technology TEXT,
#     created_at TIMESTAMP
# );

cassandra_df = output_df.select(
    "id", "repository", "title", "body", 
    "label", "ml_predicted_label", "ml_cluster", "ml_confidence",
    "severity", "technology", "created_at"
)

cassandra_query = (
    cassandra_df.writeStream
        .format("org.apache.spark.sql.cassandra")
        .option("keyspace", "devops")
        .option("table", "bug_vuln_issues_ml")
        .option("checkpointLocation", "hdfs://namenode:8020/tmp/checkpoints/cassandra_ml")
        .outputMode("append")
        .trigger(processingTime="30 seconds")
        .start()
)

# ==============================
# WRITE TO HDFS (Parquet with predictions)
# ==============================
print("📦 Archiving stream data with predictions to HDFS")

hdfs_query = (
    output_df.writeStream
        .format("parquet")
        .option("path", "hdfs://namenode:8020/data/bug_vuln_issues_ml")
        .option("checkpointLocation", "hdfs://namenode:8020/tmp/checkpoints/hdfs_ml")
        .outputMode("append")
        .trigger(processingTime="30 seconds")
        .start()
)

# ==============================
# AWAIT TERMINATION
# ==============================
print("⏳ Streaming with ML predictions to Cassandra and HDFS ...")
print("📊 Predictions include:")
print("   • ml_predicted_label: bug or vulnerability classification")
print("   • ml_cluster: topic/pattern cluster assignment")
print("   • ml_confidence: prediction confidence score")

spark.streams.awaitAnyTermination()
print("✅ Streaming job terminated")