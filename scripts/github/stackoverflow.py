from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType
import re

# ----------------------------------------------------------
# 1️⃣ Initialisation Spark
# ----------------------------------------------------------

spark = SparkSession.builder \
    .appName("StackOverflowBatch") \
    .master("spark://spark-master:7077") \
    .getOrCreate()

print("✅ Spark session initialisée")

# ----------------------------------------------------------
# 2️⃣ Lecture des données depuis HDFS
# ----------------------------------------------------------

input_path = "hdfs://namenode:8020/data/stackoverflow_raw.json"

df = spark.read.option("multiline", "true") \
    .option("mode", "PERMISSIVE") \
    .option("columnNameOfCorruptRecord", "_corrupt_record") \
    .json(input_path)

print(f"✅ Données chargées depuis {input_path}")
print(f"Nombre total de lignes : {df.count()}")

# ----------------------------------------------------------
# 3️⃣ Extraction du tag principal (technologie)
# ----------------------------------------------------------

# Si "tags" est une liste, on prend le premier élément comme technologie principale
df = df.withColumn("technology", F.element_at(F.col("tags"), 1))

# ----------------------------------------------------------
# 4️⃣ Nettoyage du texte
# ----------------------------------------------------------

def clean_text(text):
    if not text:
        return ""
    text = text.lower()
    text = re.sub(r"<[^>]+>", " ", text)       # Supprimer balises HTML
    text = re.sub(r"http\S+", " ", text)       # Supprimer URLs
    text = re.sub(r"[^a-z0-9\s]", " ", text)   # Supprimer caractères spéciaux
    text = re.sub(r"\s+", " ", text)
    return text.strip()

spark.udf.register("clean_text", clean_text, StringType())

df_clean = df.withColumn("clean_title", F.udf(clean_text, StringType())(F.col("title"))) \
    .withColumn("clean_body", F.udf(clean_text, StringType())(F.col("body"))) \
    .withColumn("combined_text", F.concat_ws(" ", F.col("clean_title"), F.col("clean_body")))

# ----------------------------------------------------------
# 5️⃣ Détection des bugs et vulnérabilités
# ----------------------------------------------------------

bug_keywords = ["error", "exception", "bug", "crash", "fail", "does not work",
                "broken", "issue", "problem", "traceback", "stack trace"]

vuln_keywords = ["sql injection", "xss", "bypass", "authentication", "unauthorized",
                 "exploit", "attack", "compromise", "access", "leak", "buffer overflow",
                 "csrf", "security", "vulnerability", "cve", "injection", "malicious"]

bug_condition = F.lit(False)
for k in bug_keywords:
    bug_condition = bug_condition | F.lower(F.col("combined_text")).contains(k)

vuln_condition = F.lit(False)
for k in vuln_keywords:
    vuln_condition = vuln_condition | F.lower(F.col("combined_text")).contains(k)

df_labeled = df_clean.withColumn(
    "label",
    F.when(vuln_condition, "vulnerability")
     .when(bug_condition, "bug")
     .otherwise("other")
)

df_filtered = df_labeled.filter(F.col("label") != "other")
print(f"✅ Nombre de questions Bugs/Vulnérabilités : {df_filtered.count()}")

# ----------------------------------------------------------
# 6️⃣ Sélection des colonnes utiles
# ----------------------------------------------------------

cols = [
    "question_id", "clean_title", "clean_body",
    "score", "view_count", "creation_date",
    "technology", "label"
]
df_final = df_filtered.select(*[c for c in cols if c in df_filtered.columns])

# ----------------------------------------------------------
# 7️⃣ Sauvegarde dans HDFS
# ----------------------------------------------------------

output_path = "hdfs://namenode:8020/data/stackoverflow_issues_parquet"
df_final.write.mode("overwrite").parquet(output_path)
print(f"✅ Données nettoyées et labellisées sauvegardées dans : {output_path}")

# ----------------------------------------------------------
# 8️⃣ Résumé global
# ----------------------------------------------------------

df_summary = df_final.groupBy("label") \
    .agg(
        F.count("*").alias("total_count"),
        F.avg("score").alias("avg_score"),
        F.avg("view_count").alias("avg_views")
    )

print("\n📊 Résumé global :")
df_summary.show()

print("\n🔍 Exemples de bugs détectés :")
df_final.filter(F.col("label") == "bug").select("clean_title", "technology", "label").show(5, truncate=60)

print("\n🔍 Exemples de vulnérabilités détectées :")
df_final.filter(F.col("label") == "vulnerability").select("clean_title", "technology", "label").show(5, truncate=60)

# ----------------------------------------------------------
# 🔟 Fin du traitement
# ----------------------------------------------------------

spark.stop()
print("🚀 Traitement StackOverflow terminé avec succès !")

ᐧ
