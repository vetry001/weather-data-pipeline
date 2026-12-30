import os

from dotenv import load_dotenv

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T
import psycopg2


# ----------------------------------
# 1. Load environment variables
# ----------------------------------

load_dotenv()


KAFKA_SERVER = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "localhost:9092"
)

KAFKA_TOPIC = os.getenv(
    "KAFKA_TOPIC",
    "weather.raw"
)

DB_CONFIG = {
    "host": os.getenv("POSTGRES_HOST", "localhost"),
    "port": int(os.getenv("POSTGRES_PORT", "5432")),
    "dbname": os.getenv("POSTGRES_DB", "weather"),
    "user": os.getenv("POSTGRES_USER", "weather"),
    "password": os.getenv(
        "POSTGRES_PASSWORD",
        "weather_dev_only"
    )
}

def write_to_postgres(batch_df, batch_id):

    if batch_df.isEmpty():
        print(f"Batch {batch_id}: No records")
        return

    columns = [
        "city",
        "observed_at",
        "ingested_at",
        "temperature_c",
        "humidity_pct",
        "wind_speed_kmh",
        "weather_code",
        "temperature_category"
    ]

    sql = """
        INSERT INTO weather_observations (
            city,
            observed_at,
            ingested_at,
            temperature_c,
            humidity_pct,
            wind_speed_kmh,
            weather_code,
            temperature_category
        )

        VALUES (%s, %s, %s, %s, %s, %s, %s, %s)

        ON CONFLICT (city, observed_at)

        DO UPDATE SET
            ingested_at = EXCLUDED.ingested_at,
            temperature_c = EXCLUDED.temperature_c,
            humidity_pct = EXCLUDED.humidity_pct,
            wind_speed_kmh = EXCLUDED.wind_speed_kmh,
            weather_code = EXCLUDED.weather_code,
            temperature_category = EXCLUDED.temperature_category

        WHERE
            weather_observations.ingested_at
            <= EXCLUDED.ingested_at
    """

    connection = psycopg2.connect(**DB_CONFIG)

    try:

        with connection:

            with connection.cursor() as cursor:

                for row in batch_df.select(*columns).toLocalIterator():

                    cursor.execute(
                        sql,
                        tuple(row)
                    )

        print(f"Batch {batch_id}: Successfully stored in PostgreSQL")

    finally:

        connection.close()


# ----------------------------------
# 2. Create Spark Session
# ----------------------------------

spark = (
    SparkSession.builder
    .appName("RealTimeWeatherAnalytics")
    .master("local[2]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

spark.conf.set(
    "spark.sql.session.timeZone",
    "UTC"
)


# ----------------------------------
# 3. Define Kafka JSON Schema
# ----------------------------------

weather_schema = T.StructType([

    T.StructField(
        "city",
        T.StringType(),
        True
    ),

    T.StructField(
        "timestamp",
        T.StringType(),
        True
    ),

    T.StructField(
        "temperature",
        T.DoubleType(),
        True
    ),

    T.StructField(
        "humidity",
        T.IntegerType(),
        True
    ),

    T.StructField(
        "wind_speed",
        T.DoubleType(),
        True
    ),

    T.StructField(
        "weather_code",
        T.IntegerType(),
        True
    ),

    T.StructField(
        "ingested_at",
        T.StringType(),
        True
    )

])


# ----------------------------------
# 4. Read Streaming Data From Kafka
# ----------------------------------

kafka_df = (
    spark.readStream
    .format("kafka")
    .option(
        "kafka.bootstrap.servers",
        KAFKA_SERVER
    )
    .option(
        "subscribe",
        KAFKA_TOPIC
    )
    .option(
        "startingOffsets",
        "earliest"
    )
    .load()
)


# ----------------------------------
# 5. Convert Kafka Bytes to JSON
# ----------------------------------

json_df = kafka_df.select(

    F.col("value")
    .cast("string")
    .alias("json_data")

)


# ----------------------------------
# 6. Parse JSON Using Schema
# ----------------------------------

parsed_df = (
    json_df
    .select(
        F.from_json(
            F.col("json_data"),
            weather_schema
        ).alias("data")
    )
    .select("data.*")
)


# ----------------------------------
# 7. Clean and Validate Data
# ----------------------------------

cleaned_df = (
    parsed_df
    .filter(
        F.col("city").isNotNull()
        & F.col("timestamp").isNotNull()
        & F.col("ingested_at").isNotNull()
        & F.col("temperature").between(-100, 70)
        & (
            F.col("humidity").isNull()
            | F.col("humidity").between(0, 100)
        )
        & (
            F.col("wind_speed").isNull()
            | (F.col("wind_speed") >= 0)
        )
    )

)


# ----------------------------------
# 8. Rename Columns
# ----------------------------------

renamed_df = (
    cleaned_df

    .withColumnRenamed(
        "temperature",
        "temperature_c"
    )

    .withColumnRenamed(
        "humidity",
        "humidity_pct"
    )

    .withColumnRenamed(
        "wind_speed",
        "wind_speed_kmh"
    )

)


# ----------------------------------
# 9. Convert Timestamps
# ----------------------------------

# Step 7 uses Asia/Kolkata in the API.
# The API timestamp has no UTC offset.
# Append +05:30 before parsing it.

timestamp_df = (
    renamed_df

    .withColumn(
        "observed_at",
        F.to_timestamp(
            F.concat(
                F.col("timestamp"),
                F.lit("+05:30")
            ),
            "yyyy-MM-dd'T'HH:mmXXX"
        )
    )

    .withColumn(
        "ingested_at",
        F.to_timestamp("ingested_at")
    )

    .drop("timestamp")

    .filter(
        F.col("observed_at").isNotNull()
        & F.col("ingested_at").isNotNull()
    )

)


# ----------------------------------
# 10. Categorize Temperature
# ----------------------------------

processed_df = (
    timestamp_df

    .withColumn(
        "temperature_category",

        F.when(
            F.col("temperature_c") < 10,
            "Cold"
        )

        .when(
            F.col("temperature_c") <= 30,
            "Normal"
        )

        .otherwise("Hot")
    )

)


# ----------------------------------
# 11. Display Processed Stream
# ----------------------------------
query = (
    processed_df.writeStream

    .foreachBatch(write_to_postgres)

    .option(
        "checkpointLocation",
        "./checkpoints/weather_postgres"
    )

    .trigger(
        processingTime="30 seconds"
    )

    .start()
)

query.awaitTermination()