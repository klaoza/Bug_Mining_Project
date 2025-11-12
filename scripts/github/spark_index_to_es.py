from pyspark.sql import SparkSession
from elasticsearch import Elasticsearch, helpers

# ✅ FIX: force compatibility with ES v8 (or 7)
es = Elasticsearch(
    "http://elasticsearch:9200",
    headers={"Accept": "application/vnd.elasticsearch+json; compatible-with=8"},
    request_timeout=60,
    max_retries=3,
    retry_on_timeout=True,
)



# -------------------------------
# 1. Spark Session
# -------------------------------
spark = (
    SparkSession.builder
    .appName("IndexToElasticsearch")
    .config("spark.cassandra.connection.host", "cassandra")
    .getOrCreate()
)

# -------------------------------
# 2. Load from Cassandra
# -------------------------------
df = (
    spark.read.format("org.apache.spark.sql.cassandra")
    .options(table="bug_vuln_issues_ml", keyspace="devops")
    .load()
)

df.show(5)

# -------------------------------
# 3. Convert to Python list
# -------------------------------
records = df.collect()
actions = [
    {
        "_index": "bug_vuln_issues",
        "_id": row.id,
        "_source": {
            "title": row.title,
            "repository": row.repository,
            "technology": row.technology,
            "severity": row.severity,
            "created_at": row.created_at,
            "label": row.label,
            "body": row.body,
        },
    }
    for row in records
]

# -------------------------------
# 4. Write to Elasticsearch
# -------------------------------
helpers.bulk(es, actions)
print(f"✅ Indexed {len(actions)} docs to Elasticsearch successfully!")

spark.stop()
