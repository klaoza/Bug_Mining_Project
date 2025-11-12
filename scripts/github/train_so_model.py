from pyspark.sql import SparkSession, functions as F
from pyspark.ml import Pipeline
from pyspark.ml.feature import Tokenizer, StopWordsRemover, HashingTF, IDF, StringIndexer, IndexToString
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import MulticlassClassificationEvaluator, ClusteringEvaluator

def prepare_tfidf_pipeline():
    """Pipeline for TF-IDF feature extraction (used by both clustering and classification)."""
    tokenizer = Tokenizer(inputCol="text", outputCol="words")
    remover = StopWordsRemover(inputCol="words", outputCol="filtered")
    tf = HashingTF(inputCol="filtered", outputCol="rawFeatures", numFeatures=10000)
    idf = IDF(inputCol="rawFeatures", outputCol="features")
    return Pipeline(stages=[tokenizer, remover, tf, idf])


def batch_process(parquet_path="hdfs://namenode:8020/data/stackoverflow_issues_parquet", k=5):
    # 1️⃣ Start Spark
    spark = (
        SparkSession.builder
        .appName("StackOverflow_BugVuln_BatchProcess")
        
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    # 2️⃣ Load pre-cleaned StackOverflow data
    df = spark.read.parquet(parquet_path)
    df = df.filter(F.col("label").isin("bug", "vulnerability"))
    df = df.withColumn("text", F.concat_ws(" ", "clean_title", "clean_body"))
    print(f"📥 Loaded {df.count()} records for training")

    # 3️⃣ TF-IDF feature extraction
    tfidf_pipeline = prepare_tfidf_pipeline()
    tfidf_model = tfidf_pipeline.fit(df)
    df_tfidf = tfidf_model.transform(df)

    # 4️⃣ Unsupervised clustering on TF-IDF vectors
    kmeans = KMeans(featuresCol="features", predictionCol="cluster", k=k, seed=42)
    cluster_model = kmeans.fit(df_tfidf)
    df_clustered = cluster_model.transform(df_tfidf)

    evaluator = ClusteringEvaluator(featuresCol="features", predictionCol="cluster")
    silhouette = evaluator.evaluate(df_clustered)
    print(f"🧭 Silhouette Score (cluster quality): {silhouette:.3f}")

    df_clustered.select("cluster", "text").show(10, truncate=60)

    # 5️⃣ Classification (bug vs vulnerability)
    label_indexer = StringIndexer(inputCol="label", outputCol="label_index")
    lr = LogisticRegression(labelCol="label_index", featuresCol="features", maxIter=50)
    label_converter = IndexToString(
        inputCol="prediction", outputCol="predicted_label", labels=label_indexer.fit(df_clustered).labels
    )

    classification_pipeline = Pipeline(stages=[label_indexer, lr, label_converter])
    classifier_model = classification_pipeline.fit(df_clustered)
    df_pred = classifier_model.transform(df_clustered)

    # 6️⃣ Evaluate classification
    evaluator = MulticlassClassificationEvaluator(
        labelCol="label_index", predictionCol="prediction", metricName="accuracy"
    )
    acc = evaluator.evaluate(df_pred)
    print(f"✅ Classification Accuracy: {acc:.3f}")

    df_pred.select("label", "predicted_label", "cluster", "text").show(10, truncate=60)

    # 7️⃣ Save all models to HDFS
    tfidf_path = "hdfs://namenode:8020/models/so_tfidf_pipeline"
    cluster_path = "hdfs://namenode:8020/models/so_kmeans_clusters"
    classifier_path = "hdfs://namenode:8020/models/so_lr_classifier"

    tfidf_model.write().overwrite().save(tfidf_path)
    cluster_model.write().overwrite().save(cluster_path)
    classifier_model.write().overwrite().save(classifier_path)

    print("📦 Models saved to:")
    print(f"   • TF-IDF Pipeline → {tfidf_path}")
    print(f"   • KMeans Clusters → {cluster_path}")
    print(f"   • Classifier      → {classifier_path}")

    spark.stop()
    return df_pred, tfidf_model, cluster_model, classifier_model
if __name__ == "__main__":
    batch_process()