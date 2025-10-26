from airflow import DAG
from airflow.providers.http.hooks.http import HttpHook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.decorators import task
from datetime import datetime


POSTGRES_CONN_ID = 'postgres'
API_CONN_ID = 'open_meteo_api'

# ---------------------------------------------------
# List of capital cities with coordinates
# (you can expand this list as needed)
# ---------------------------------------------------
CITIES = [
    {'city': 'London', 'lat': 51.5074, 'lon': -0.1278},
    {'city': 'Paris', 'lat': 48.8566, 'lon': 2.3522},
    {'city': 'Berlin', 'lat': 52.5200, 'lon': 13.4050},
    {'city': 'Rome', 'lat': 41.9028, 'lon': 12.4964},
    {'city': 'Madrid', 'lat': 40.4168, 'lon': -3.7038},
    {'city': 'Ottawa', 'lat': 45.4215, 'lon': -75.6993},
    {'city': 'Washington DC', 'lat': 38.9072, 'lon': -77.0369},
    {'city': 'Tokyo', 'lat': 35.6895, 'lon': 139.6917},
    {'city': 'Canberra', 'lat': -35.2809, 'lon': 149.1300},
    {'city': 'Abuja', 'lat': 9.0579, 'lon': 7.4951},
    {'city': 'Nairobi', 'lat': -1.2921, 'lon': 36.8219},
    {'city': 'Beijing', 'lat': 39.9042, 'lon': 116.4074},
    {'city': 'New Delhi', 'lat': 28.6139, 'lon': 77.2090},
    {'city': 'Moscow', 'lat': 55.7558, 'lon': 37.6173},
    {'city': 'Brasília', 'lat': -15.7939, 'lon': -47.8828}
]


default_args = {
    'owner': 'airflow',
    'start_date': datetime(2025, 10, 17)
}

with DAG(
    dag_id='etl_global_weather',
    default_args=default_args,
    schedule='@daily',
    catchup=False
) as dag:

    @task()
    def extract_weather():
        """Fetch current weather for all cities."""
        hook = HttpHook(method='GET', http_conn_id=API_CONN_ID)
        all_weather = []

        for city in CITIES:
            endpoint = f"/v1/forecast?latitude={city['lat']}&longitude={city['lon']}&current_weather=true"
            response = hook.run(endpoint=endpoint)

            if response.status_code == 200:
                data = response.json()
                data['city'] = city['city']
                all_weather.append(data)
            else:
                raise Exception(f"Failed to fetch weather for {city['city']}: {response.status_code}")

        return all_weather

    @task()
    def transform_weather(all_weather):
        """Extract key fields and structure for database insert."""
        transformed_records = []

        for w in all_weather:
            current_weather = w.get('current_weather', {})
            transformed_records.append({
                'city': w['city'],
                'latitude': w.get('latitude'),
                'longitude': w.get('longitude'),
                'temperature': current_weather.get('temperature'),
                'windspeed': current_weather.get('windspeed'),
                'winddirection': current_weather.get('winddirection'),
                'weathercode': current_weather.get('weathercode'),
                'time': current_weather.get('time')
            })

        return transformed_records

    @task()
    def load_weather(transformed_records):
        """Load all records into PostgreSQL."""
        pg_hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
        conn = pg_hook.get_conn()
        cursor = conn.cursor()

        cursor.execute("""
            CREATE TABLE IF NOT EXISTS weather (
                city TEXT,
                latitude FLOAT,
                longitude FLOAT,
                temperature FLOAT,
                windspeed FLOAT,
                winddirection FLOAT,
                weathercode FLOAT,
                time TIMESTAMP
            )
        """)

        for record in transformed_records:
            cursor.execute("""
                INSERT INTO weather (city, latitude, longitude, temperature, windspeed, winddirection, weathercode, time)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            """, (
                record['city'],
                record['latitude'],
                record['longitude'],
                record['temperature'],
                record['windspeed'],
                record['winddirection'],
                record['weathercode'],
                record['time']
            ))

        conn.commit()
        conn.close()

    # ----------------------------
    # DAG Task Flow
    # ----------------------------
    weather_data = extract_weather()
    transformed = transform_weather(weather_data)
    load_weather(transformed)
