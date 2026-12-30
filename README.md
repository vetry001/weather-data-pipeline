# Real-Time Weather Analytics Platform

A near-real-time data engineering pipeline that collects weather observations for five Indian cities, streams them through Apache Kafka, processes them with Apache Spark Structured Streaming, stores them in PostgreSQL, and visualizes them with Streamlit.

## Architecture

<img width="1279" height="547" alt="design" src="https://github.com/user-attachments/assets/092b86bb-effc-4a62-abfb-af05b1a9814b" />


```text
Open-Meteo Current Weather API
            |
            v
Python Producer (polls every 5 minutes)
            |
            v
Apache Kafka (topic: weather.raw)
            |
            v
Apache Spark Structured Streaming
  - parse & validate JSON
  - convert timestamps to UTC
  - categorize temperature
            |
            v
PostgreSQL (weather_observations)
            |
            v
Streamlit Dashboard
```

## Cities

| City | Latitude | Longitude |
|---|---:|---:|
| Chennai | 13.0827 | 80.2707 |
| Bengaluru | 12.9716 | 77.5946 |
| Hyderabad | 17.3850 | 78.4867 |
| Mumbai | 19.0760 | 72.8777 |
| Delhi | 28.6139 | 77.2090 |

## Tech Stack

| Layer | Tool |
|---|---|
| Ingestion | Python 3.11, Open-Meteo API |
| Streaming | Apache Kafka 3.9.1 |
| Processing | Apache Spark / PySpark 3.5.5, Java 17 |
| Storage | PostgreSQL 16 |
| Dashboard | Streamlit, Pandas |
| Infrastructure | Docker Compose |

## Project Structure

```text
weather-data-pipeline/
├── producer/
│   ├── weather_api.py       # Open-Meteo API client
│   └── producer.py          # Kafka producer
├── spark/
│   └── stream_weather.py    # Spark Structured Streaming job
├── db/
│   └── init.sql             # Schema definition
├── dashboard/
│   └── app.py               # Streamlit dashboard
├── tests/
│   └── test_data_quality.py # Data quality checks
├── docker-compose.yml
├── requirements.txt
└── .env.example
```

## Dashboard Features

- Latest weather observations per city
- Temperature trends and comparisons
- Humidity and wind-speed charts
- Configurable high-temperature threshold alert
- City filtering and data freshness status

## Data Quality

- Field validation and range checks in Spark before writing
- Composite primary key `(city, observed_at)` prevents duplicate rows
- Spark checkpointing for exactly-once processing across restarts
- Idempotent upserts for safe replay

## References

- [Open-Meteo API](https://open-meteo.com/en/docs)
- [Apache Kafka](https://kafka.apache.org/documentation/)
- [Spark Structured Streaming](https://spark.apache.org/docs/3.5.5/structured-streaming-programming-guide.html)
- [PostgreSQL](https://www.postgresql.org/docs/)
- [Streamlit](https://docs.streamlit.io/)

