import json
import os
import time
import logging

from datetime import datetime, timezone

from kafka import KafkaProducer
from dotenv import load_dotenv

from weather_api import get_weather, CITIES

#Load env
load_dotenv()

#logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

KAFKA_SERVER = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "localhost:9092"
)

KAFKA_TOPIC = os.getenv(
    "KAFKA_TOPIC",
    "weather.raw"
)

POLL_SECONDS = max(
    60,
    int(os.getenv("POLL_SECONDS", "300"))
)

producer = KafkaProducer(
    bootstrap_servers= KAFKA_SERVER,
    value_serializer = lambda value: json.dumps(
        value
    ).encode("utf-8"),
    key_serializer = lambda key: key.encode("utf-8"),
    acks="all",
    retries=5
)

def collect_and_publish_weather():

    for city, coordinates in CITIES.items():
        latitude, longitude = coordinates

        try:
            #fetch
            weather = get_weather(latitude,longitude)

            current = weather["current"]
            #standardized weather message
            weather_data = {
                "city": city,
                "timestamp": current["time"],
                "temperature": current["temperature_2m"],
                "humidity": current["relative_humidity_2m"],
                "wind_speed": current["wind_speed_10m"],
                "weather_code": current["weather_code"],
                "ingested_at": datetime.now(
                    timezone.utc
                ).isoformat()
            }

            #send message
            future = producer.send(
                topic = KAFKA_TOPIC,
                key = city,
                value = weather_data
            )

            #kafka acknowledgement
            metadata = future.get(timeout=30)
            logging.info(
                "Published %s | Partition: %s | offset: %s",
                city,
                metadata.partition,
                metadata.offset
            )

        except Exception as error:
            logging.error(
                "Failed to publish weather for %s: %s",
                city,
                error
            )

def main():
    logging.info("Starting Weather Kafka Producer")

    try:
        while True:
            collect_and_publish_weather()
            producer.flush()
            logging.info(
                "Waiting %s seconds before next poll",
                POLL_SECONDS
            )
            time.sleep(POLL_SECONDS)
    except KeyboardInterrupt:
        logging.info("Stopping Weather Kafka Producer")
    finally:
        producer.close()

if __name__ == "__main__":
    main()
