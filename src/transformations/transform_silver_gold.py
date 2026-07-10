import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_timestamp, year, month, dayofmonth, hour
from delta import configure_spark_with_delta_pip

# 1. Initialize Local Spark Session with Delta Support
builder = SparkSession.builder \
    .appName("NZ-PowerStream-Transformations") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .config("spark.databricks.delta.retentionDurationCheck.enabled", "false")

spark = configure_spark_with_delta_pip(builder).getOrCreate()

# Paths
BRONZE_DIR = "data/bronze"
SILVER_DIR = "data/silver"
GOLD_DIR = "data/gold"

def process_weather_data():
    print("🚀 Starting Spark Transformation Pipeline...")
    
    # ------------------------------------------------------------
    # SILVER LAYER: Ingest and Clean
    # ------------------------------------------------------------
    # Find the file we generated in Phase 1
    csv_files = [f for f in os.listdir(BRONZE_DIR) if f.startswith("weather_waitaki")]
    if not csv_files:
        print("❌ No Bronze weather data found! Run your ingestion script first.")
        return
    
    bronze_path = os.path.join(BRONZE_DIR, csv_files[0])
    
    # Read raw CSV
    df_raw = spark.read.option("header", "true").option("inferSchema", "true").csv(bronze_path)
    
    # Clean up schemas, handle nulls, and ensure correct data types
    df_silver = df_raw.withColumn("timestamp_parsed", to_timestamp(col("timestamp_nz"), "yyyy-MM-dd'T'HH:mm")) \
                      .withColumn("precipitation_mm", col("precipitation_mm").cast("float")) \
                      .withColumn("wind_speed_kmh", col("wind_speed_kmh").cast("float")) \
                      .withColumn("temperature_c", col("temperature_c").cast("float")) \
                      .drop("timestamp_nz")
    
    # Save to Local Silver Layer as Delta Format
    print("💾 Writing to Silver Layer (Delta)...")
    df_silver.write.format("delta").mode("overwrite").save(SILVER_DIR)
    
    # ------------------------------------------------------------
    # GOLD LAYER: Business Modeling (Dimension & Fact Tables)
    # ------------------------------------------------------------
    # Read back from Silver to keep layers decoupled
    silver_data = spark.read.format("delta").load(SILVER_DIR)
    
    # Create Time Dimension (Crucial for Business Analysts to filter by year/month/hour)
    print("📐 Creating DimDate Table for Gold Layer...")
    dim_date = silver_data.select("timestamp_parsed").distinct() \
        .withColumn("year", year(col("timestamp_parsed"))) \
        .withColumn("month", month(col("timestamp_parsed"))) \
        .withColumn("day", dayofmonth(col("timestamp_parsed"))) \
        .withColumn("hour", hour(col("timestamp_parsed"))) \
        .withColumnRenamed("timestamp_parsed", "time_key")
    
    dim_date.write.format("delta").mode("overwrite").save(os.path.join(GOLD_DIR, "dim_date"))
    
    # Create Fact Table (The core metrics)
    print("📐 Creating FactWeather Table for Gold Layer...")
    fact_weather = silver_data.select(
        col("timestamp_parsed").alias("time_key"),
        col("node_region"),
        col("precipitation_mm"),
        col("wind_speed_kmh"),
        col("temperature_c")
    )
    
    fact_weather.write.format("delta").mode("overwrite").save(os.path.join(GOLD_DIR, "fact_weather"))
    
    print("✅ Gold Layer processing complete! Data is structured and optimized.")

if __name__ == "__main__":
    process_weather_data()
    spark.stop()