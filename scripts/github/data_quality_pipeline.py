"""
Big Data Pipeline - Data Quality & Deduplication
=================================================
This script handles data cleaning, deduplication, and validation
for the GitHub/StackOverflow bug vulnerability pipeline.

Usage:
    python data_quality_pipeline.py --mode [inspect|clean|validate]
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, trim, lower, regexp_replace, sha2, concat_ws,
    row_number, count, when, length, isnan, isnull
)
from pyspark.sql.window import Window
from pyspark.sql.types import StructType, StringType, TimestampType
import argparse

# ============================================================================
# SPARK SESSION WITH HDFS & CASSANDRA
# ============================================================================
def create_spark_session():
    """Initialize Spark with all necessary configurations"""
    spark = (
        SparkSession.builder
        .appName("DataQualityPipeline")
        .config("spark.cassandra.connection.host", "cassandra")
        .config("spark.cassandra.connection.port", "9042")
        .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:8020")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.adaptive.enabled", "true")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark

# ============================================================================
# DATA INSPECTION FUNCTIONS
# ============================================================================
def inspect_cassandra_data(spark):
    """Inspect Cassandra data for quality issues"""
    print("\n" + "="*80)
    print("📊 CASSANDRA DATA INSPECTION")
    print("="*80)
    
    df = (
        spark.read
        .format("org.apache.spark.sql.cassandra")
        .option("keyspace", "devops")
        .option("table", "bug_vuln_issues")
        .load()
    )
    
    print(f"\n✓ Total records: {df.count()}")
    print(f"✓ Total partitions: {df.rdd.getNumPartitions()}")
    
    # Show sample
    print("\n📝 Sample records:")
    df.select("id", "title", "repository", "label", "severity").show(10, truncate=60)
    
    # Duplicate detection by title + repository
    print("\n🔍 Checking for duplicates (by title + repository)...")
    dup_df = (
        df.groupBy("title", "repository")
        .agg(count("*").alias("count"))
        .filter(col("count") > 1)
        .orderBy(col("count").desc())
    )
    
    dup_count = dup_df.count()
    print(f"✗ Found {dup_count} duplicate title+repository combinations")
    
    if dup_count > 0:
        print("\n❌ Top duplicates:")
        dup_df.show(20, truncate=60)
    
    # Data quality checks
    print("\n🔬 Data Quality Checks:")
    print(f"✓ NULL titles: {df.filter(col('title').isNull()).count()}")
    print(f"✓ NULL labels: {df.filter(col('label').isNull()).count()}")
    print(f"✓ Empty titles: {df.filter(trim(col('title')) == '').count()}")
    print(f"✓ Missing severity: {df.filter(col('severity').isNull()).count()}")
    
    # Label distribution
    print("\n📈 Label Distribution:")
    df.groupBy("label").count().orderBy(col("count").desc()).show()
    
    print("\n📈 Severity Distribution:")
    df.groupBy("severity").count().orderBy(col("count").desc()).show()
    
    return df

def inspect_hdfs_data(spark):
    """Inspect HDFS parquet data"""
    print("\n" + "="*80)
    print("📦 HDFS DATA INSPECTION")
    print("="*80)
    
    try:
        df = spark.read.parquet("hdfs://namenode:8020/data/bug_vuln_issues")
        print(f"\n✓ Total records in HDFS: {df.count()}")
        
        # Show schema
        print("\n📋 Schema:")
        df.printSchema()
        
        # Check for duplicates
        print("\n🔍 Checking HDFS duplicates...")
        dup_count = (
            df.groupBy("title", "repository")
            .agg(count("*").alias("count"))
            .filter(col("count") > 1)
            .count()
        )
        print(f"✗ Found {dup_count} duplicate combinations in HDFS")
        
        return df
    except Exception as e:
        print(f"❌ Error reading HDFS: {e}")
        return None

# ============================================================================
# DATA CLEANING FUNCTIONS
# ============================================================================
def normalize_text_fields(df):
    """Normalize and clean text fields"""
    print("\n🧹 Normalizing text fields...")
    
    # Trim whitespace, normalize case for matching
    df = df.withColumn("title_normalized", 
                       lower(trim(regexp_replace(col("title"), r'\s+', ' '))))
    df = df.withColumn("body_normalized", 
                       lower(trim(regexp_replace(col("body"), r'\s+', ' '))))
    
    # Remove records with empty titles
    initial_count = df.count()
    df = df.filter((col("title_normalized") != "") & col("title_normalized").isNotNull())
    removed = initial_count - df.count()
    print(f"✓ Removed {removed} records with empty titles")
    
    return df

def deduplicate_data(df, method="title_repo"):
    """
    Remove duplicates using specified method
    
    Methods:
    - title_repo: Keep first occurrence of title+repository combination
    - content_hash: Use SHA2 hash of title+body+repository
    - keep_latest: Keep record with most recent timestamp
    """
    print(f"\n🔄 Deduplicating using method: {method}")
    
    initial_count = df.count()
    
    if method == "title_repo":
        # Create deduplication key
        window = Window.partitionBy("title_normalized", "repository").orderBy(col("created_at").desc_nulls_last())
        df_dedup = (
            df.withColumn("row_num", row_number().over(window))
            .filter(col("row_num") == 1)
            .drop("row_num")
        )
    
    elif method == "content_hash":
        # Create hash of meaningful content
        df = df.withColumn(
            "content_hash",
            sha2(concat_ws("|", col("title_normalized"), col("repository"), col("body_normalized")), 256)
        )
        window = Window.partitionBy("content_hash").orderBy(col("created_at").desc_nulls_last())
        df_dedup = (
            df.withColumn("row_num", row_number().over(window))
            .filter(col("row_num") == 1)
            .drop("row_num", "content_hash")
        )
    
    elif method == "keep_latest":
        # For records with same title+repo, keep the one with latest timestamp
        window = Window.partitionBy("title", "repository").orderBy(col("created_at").desc_nulls_last())
        df_dedup = (
            df.withColumn("row_num", row_number().over(window))
            .filter(col("row_num") == 1)
            .drop("row_num")
        )
    
    final_count = df_dedup.count()
    removed = initial_count - final_count
    print(f"✓ Removed {removed} duplicates ({initial_count} → {final_count})")
    
    return df_dedup

def validate_data_quality(df):
    """Validate cleaned data meets quality standards"""
    print("\n✅ Validating data quality...")
    
    issues = []
    
    # Check for nulls in critical fields
    null_checks = {
        "title": df.filter(col("title").isNull()).count(),
        "label": df.filter(col("label").isNull()).count(),
        "repository": df.filter(col("repository").isNull()).count(),
    }
    
    for field, null_count in null_checks.items():
        if null_count > 0:
            issues.append(f"❌ {null_count} NULL values in {field}")
        else:
            print(f"✓ No NULL values in {field}")
    
    # Check for valid labels
    valid_labels = ["bug", "vulnerability"]
    invalid_labels = df.filter(~col("label").isin(valid_labels)).count()
    if invalid_labels > 0:
        issues.append(f"❌ {invalid_labels} records with invalid labels")
    else:
        print("✓ All labels are valid")
    
    # Check for valid severity
    valid_severity = ["low", "medium", "high", "critical"]
    invalid_severity = df.filter(~col("severity").isin(valid_severity)).count()
    if invalid_severity > 0:
        issues.append(f"❌ {invalid_severity} records with invalid severity")
    else:
        print("✓ All severity values are valid")
    
    # Check title length
    short_titles = df.filter(length(col("title")) < 10).count()
    if short_titles > 0:
        print(f"⚠️  {short_titles} records with very short titles (<10 chars)")
    
    if issues:
        print("\n⚠️  Quality Issues Found:")
        for issue in issues:
            print(f"  {issue}")
        return False
    else:
        print("\n✅ All quality checks passed!")
        return True

# ============================================================================
# CASSANDRA OPERATIONS
# ============================================================================
def truncate_cassandra_table(spark):
    """Truncate Cassandra table (use with caution!)"""
    print("\n⚠️  TRUNCATING CASSANDRA TABLE...")
    response = input("Are you sure? This will delete all data. Type 'YES' to confirm: ")
    
    if response == "YES":
        # Since Spark doesn't support TRUNCATE, we need to use CQL
        print("❌ Cannot truncate via Spark. Use cqlsh:")
        print("   docker exec -it cassandra cqlsh")
        print("   TRUNCATE devops.bug_vuln_issues;")
    else:
        print("✓ Truncation cancelled")

def write_clean_data_to_cassandra(df, mode="append"):
    """Write cleaned data back to Cassandra"""
    print(f"\n💾 Writing {df.count()} clean records to Cassandra (mode: {mode})...")
    
    # Drop normalized columns (not in Cassandra schema)
    cols_to_write = ["id", "repository", "title", "body", "label", "severity", "technology", "created_at"]
    df_write = df.select(*[c for c in cols_to_write if c in df.columns])
    
    try:
        (
            df_write.write
            .format("org.apache.spark.sql.cassandra")
            .option("keyspace", "devops")
            .option("table", "bug_vuln_issues")
            .mode(mode)
            .save()
        )
        print("✅ Successfully written to Cassandra!")
        return True
    except Exception as e:
        print(f"❌ Error writing to Cassandra: {e}")
        return False

def write_clean_data_to_hdfs(df, path="hdfs://namenode:8020/data/bug_vuln_issues_clean"):
    """Write cleaned data to HDFS"""
    print(f"\n💾 Writing clean data to HDFS: {path}")
    
    try:
        df.write.mode("overwrite").parquet(path)
        print("✅ Successfully written to HDFS!")
        return True
    except Exception as e:
        print(f"❌ Error writing to HDFS: {e}")
        return False

# ============================================================================
# MAIN EXECUTION
# ============================================================================
def main():
    parser = argparse.ArgumentParser(description="Data Quality Pipeline")
    parser.add_argument("--mode", choices=["inspect", "clean", "validate", "full"], 
                       default="inspect", help="Operation mode")
    parser.add_argument("--dedup-method", choices=["title_repo", "content_hash", "keep_latest"],
                       default="content_hash", help="Deduplication method")
    parser.add_argument("--source", choices=["cassandra", "hdfs"], 
                       default="cassandra", help="Data source")
    
    args = parser.parse_args()
    
    spark = create_spark_session()
    print(f"\n🚀 Starting Data Quality Pipeline - Mode: {args.mode}")
    
    try:
        if args.mode == "inspect":
            # Inspection mode
            if args.source == "cassandra":
                inspect_cassandra_data(spark)
            else:
                inspect_hdfs_data(spark)
        
        elif args.mode == "clean":
            # Cleaning mode
            print("\n⚠️  CLEANING MODE - This will process and deduplicate data")
            
            # Read source data
            if args.source == "cassandra":
                df = (
                    spark.read
                    .format("org.apache.spark.sql.cassandra")
                    .option("keyspace", "devops")
                    .option("table", "bug_vuln_issues")
                    .load()
                )
            else:
                df = spark.read.parquet("hdfs://namenode:8020/data/bug_vuln_issues")
            
            # Clean pipeline
            df_clean = normalize_text_fields(df)
            df_clean = deduplicate_data(df_clean, method=args.dedup_method)
            
            # Validate
            is_valid = validate_data_quality(df_clean)
            
            if is_valid:
                # Save cleaned data
                write_clean_data_to_hdfs(df_clean)
                print("\n✅ Clean data saved to HDFS at: hdfs://namenode:8020/data/bug_vuln_issues_clean")
                print("   Review the data, then manually reload to Cassandra if needed")
            else:
                print("\n⚠️  Data quality issues found. Please fix before writing to Cassandra.")
        
        elif args.mode == "validate":
            # Validation only
            df = (
                spark.read
                .format("org.apache.spark.sql.cassandra")
                .option("keyspace", "devops")
                .option("table", "bug_vuln_issues")
                .load()
            )
            validate_data_quality(df)
        
        elif args.mode == "full":
            # Full pipeline with user confirmation
            print("\n🔄 FULL CLEANING PIPELINE")
            print("This will:")
            print("  1. Read data from Cassandra")
            print("  2. Normalize and deduplicate")
            print("  3. Validate quality")
            print("  4. Save to HDFS (clean version)")
            
            proceed = input("\nProceed? (yes/no): ")
            if proceed.lower() != "yes":
                print("❌ Aborted")
                return
            
            # Execute full pipeline
            df = inspect_cassandra_data(spark)
            df_clean = normalize_text_fields(df)
            df_clean = deduplicate_data(df_clean, method=args.dedup_method)
            is_valid = validate_data_quality(df_clean)
            
            if is_valid:
                write_clean_data_to_hdfs(df_clean)
                print("\n" + "="*80)
                print("✅ PIPELINE COMPLETE!")
                print("="*80)
                print("\nNext steps:")
                print("1. Review clean data in HDFS")
                print("2. If satisfied, truncate Cassandra table")
                print("3. Load clean data back to Cassandra")
                print("4. Run your ML model notebook")
    
    finally:
        spark.stop()

if __name__ == "__main__":
    main()