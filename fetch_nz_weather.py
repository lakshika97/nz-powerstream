from datetime import datetime, timedelta
import os
import pandas as pd
import requests

# 1. Define Local Landing Path (Simulating the 'Bronze' Data Lake layer)
OUTPUT_DIR = "data/bronze"
os.makedirs(OUTPUT_DIR, exist_ok=True)

# 2. Define Parameters for NZ Energy Node (Waitaki Catchment area coordinates)
# This region feeds major hydro schemes supplying power to the national grid.
PARAMS = {
    "latitude": -44.19,  # Near Lake Pukaki / Tekapo Hydro
    "longitude": 170.21,
    "hourly": ["precipitation", "wind_speed_10m", "temperature_2m"],
    "timezone": "Pacific/Auckland",
    # Fetching the last 7 days of historical weather data
    "start_date": (datetime.now() - timedelta(days=7)).strftime("%Y-%m-%d"),
    "end_date": (datetime.now() - timedelta(days=1)).strftime("%Y-%m-%d"),
}

URL = "https://archive-api.open-meteo.com/v1/archive"


def fetch_nz_weather_data():
    print(f"📡 Fetching data from Open-Meteo for coordinates: {PARAMS['latitude']}, {PARAMS['longitude']}...")

    try:
        response = requests.get(URL, params=PARAMS)
        response.raise_for_status()
        data = response.json()

        # Parse the JSON response into flat rows
        hourly_data = data["hourly"]
        df = pd.DataFrame(
            {
                "timestamp_nz": hourly_data["time"],
                "precipitation_mm": hourly_data["precipitation"],
                "wind_speed_kmh": hourly_data["wind_speed_10m"],
                "temperature_c": hourly_data["temperature_2m"],
                "node_region": "Waitaki_Hydro",
            }
        )

        # 3. Export to our "Local Bronze" storage
        filename = f"weather_waitaki_{PARAMS['start_date']}_to_{PARAMS['end_date']}.csv"
        file_path = os.path.join(OUTPUT_DIR, filename)
        df.to_csv(file_path, index=False)

        print(f"✅ Success! Raw data saved locally to: {file_path}")
        print(df.head(5))  # Preview the first few rows

    except Exception as e:
        print(f"❌ Error fetching or processing data: {e}")


if __name__ == "__main__":
    fetch_nz_weather_data()