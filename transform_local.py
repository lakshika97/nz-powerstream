import os
import pandas as pd

# 1. Define paths and automatically create directories to avoid path errors
BRONZE_DIR = "data/bronze"
SILVER_DIR = "data/silver"
GOLD_DIR = "data/gold"

for folder in [SILVER_DIR, GOLD_DIR]:
    os.makedirs(folder, exist_ok=True)

def process_data_with_pandas():
    print("🚀 Starting Local Pandas Transformation Pipeline...")
    
    # ------------------------------------------------------------
    # 1. BRONZE LAYER: Read raw CSV
    # ------------------------------------------------------------
    if not os.path.exists(BRONZE_DIR):
        print(f"❌ Error: '{BRONZE_DIR}' directory does not exist. Run your ingestion script first!")
        return
        
    csv_files = [f for f in os.listdir(BRONZE_DIR) if f.startswith("weather_waitaki")]
    if not csv_files:
        print("❌ Error: No raw data file found in data/bronze!")
        return
    
    bronze_file_path = os.path.join(BRONZE_DIR, csv_files[0])
    print(f"📖 Reading raw data from: {bronze_file_path}")
    df_raw = pd.read_csv(bronze_file_path)
    
    # ------------------------------------------------------------
    # 2. SILVER LAYER: Clean & Standardize
    # ------------------------------------------------------------
    print("🧹 Cleaning data for Silver Layer...")
    df_silver = df_raw.copy()
    
    # Enforce clear data types and parse datetimes
    df_silver['timestamp_parsed'] = pd.to_datetime(df_silver['timestamp_nz'])
    df_silver['precipitation_mm'] = df_silver['precipitation_mm'].astype(float)
    df_silver['wind_speed_kmh'] = df_silver['wind_speed_kmh'].astype(float)
    df_silver['temperature_c'] = df_silver['temperature_c'].astype(float)
    
    # Drop the original unparsed column
    df_silver = df_silver.drop(columns=['timestamp_nz'])
    
    # Save clear copy to Silver directory
    silver_file_path = os.path.join(SILVER_DIR, "clean_weather_data.csv")
    df_silver.to_csv(silver_file_path, index=False)
    print(f"💾 Saved clean data to: {silver_file_path}")
    
    # ------------------------------------------------------------
    # 3. GOLD LAYER: Business Data Modeling (Star Schema)
    # ------------------------------------------------------------
    print("📐 Modeling data into Star Schema for Gold Layer...")
    
    # Create Time Dimension Table (DimDate) - Crucial for regional aggregation
    dim_date = pd.DataFrame()
    dim_date['time_key'] = df_silver['timestamp_parsed'].unique()
    dim_date['year'] = dim_date['time_key'].dt.year
    dim_date['month'] = dim_date['time_key'].dt.month
    dim_date['day'] = dim_date['time_key'].dt.day
    dim_date['hour'] = dim_date['time_key'].dt.hour
    
    # Create Fact Table (FactWeather)
    fact_weather = df_silver[['timestamp_parsed', 'node_region', 'precipitation_mm', 'wind_speed_kmh', 'temperature_c']].copy()
    fact_weather = fact_weather.rename(columns={'timestamp_parsed': 'time_key'})
    
    # Save clean Dimension and Fact tables to Gold directory
    dim_date.to_csv(os.path.join(GOLD_DIR, "dim_date.csv"), index=False)
    fact_weather.to_csv(os.path.join(GOLD_DIR, "fact_weather.csv"), index=False)
    
    print("✅ Gold Layer processing complete! Dim and Fact tables created successfully.")

if __name__ == "__main__":
    process_data_with_pandas()