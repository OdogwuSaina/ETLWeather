# ETL Global Weather Pipeline - README

## Overview

This Apache Airflow DAG fetches current weather data for multiple global capital cities, transforms the data, and loads it into a PostgreSQL database. The pipeline is orchestrated using Astro CLI for streamlined execution and management.

**Acknowledgement:** Original content inspired by [Krish Naik](https://www.youtube.com/watch?v=Y_vQyMljDsE).

## Features

- **Extraction**: Uses `HttpHook` to fetch current weather data from Open-Meteo API.
- **Transformation**: Extracts key fields like temperature, wind speed, wind direction, and weather codes.
- **Load**: Stores the transformed data into a PostgreSQL table named `weather`.
- **Orchestration**: Managed with Airflow DAG and Astro CLI.
- **Schedule**: Runs daily.

## DAG Details

- **DAG ID**: `etl_global_weather`
- **Owner**: `airflow`
- **Start Date**: October 17, 2025
- **Schedule**: `@daily`
- **Catchup**: Disabled

## Prerequisites

- Python 3.9+
- Apache Airflow installed
- Astro CLI installed
- PostgreSQL database accessible with connection ID `postgres`
- Open-Meteo API connection configured in Airflow as `open_meteo_api`

## Dependencies

- `apache-airflow`
- `apache-airflow-providers-http`
- `apache-airflow-providers-postgres`
- `psycopg2` (or `psycopg2-binary`)

## Installation / Setup

1. **Clone repository**

```bash
git clone <repo_url>
cd <repo_directory>
```

2. **Set up Airflow connections**

- **PostgreSQL**: `POSTGRES_CONN_ID = 'postgres'`
- **API**: `API_CONN_ID = 'open_meteo_api'`

3. **Install dependencies**

```bash
pip install -r requirements.txt
```

4. **Run the DAG using Astro CLI**

```bash
astro dev start
```

## Table Schema (`weather`)

| Column        | Type      |
| ------------- | --------- |
| city          | TEXT      |
| latitude      | FLOAT     |
| longitude     | FLOAT     |
| temperature   | FLOAT     |
| windspeed     | FLOAT     |
| winddirection | FLOAT     |
| weathercode   | FLOAT     |
| time          | TIMESTAMP |

## DAG Task Flow

```
extract_weather -> transform_weather -> load_weather
```

- **extract_weather**: Fetches weather data for each city.
- **transform_weather**: Transforms API data into structured format.
- **load_weather**: Inserts data into PostgreSQL `weather` table.

## Cities Tracked

- London, Paris, Berlin, Rome, Madrid
- Ottawa, Washington DC
- Tokyo, Canberra
- Abuja, Nairobi
- Beijing, New Delhi, Moscow, Brasília

## Notes

- Expand the `CITIES` list as needed for additional cities.
- Ensure PostgreSQL database is running and accessible before running the DAG.
- Astro CLI provides a local development environment and task monitoring.

## Future Enhancements

- Add historical weather data extraction.
- Integrate data quality checks before load.
- Extend to multi-region deployments and use Airflow Variables for dynamic city lists.
- Include alerts for failed API requests or load failures.

## License

MIT License
